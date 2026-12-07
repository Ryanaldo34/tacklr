package vfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr/internal/rest"
	"github.com/ryanaldo34/tacklr/vfs/internal/httprange"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// graphItemFields is the driveItem $select: only what graphItem keeps.
const graphItemFields = "id,name,size,cTag,lastModifiedDateTime,folder,file,package"

// Graph opens a user's OneDrive or SharePoint folder through the Graph v1.0
// REST API (no Microsoft SDK), which authenticates with the slot's Token:
// an unbound member is skipped, and a binding of another provider fails. base
// is the API root, ending in "/" ("" for the public Graph endpoint; set it
// for a national cloud or a proxy); httpClient nil is http.DefaultClient.
// The binding's driveId, else the drive of its siteId, else the user's own
// drive (a personal account only) holds the folder, its itemId (the drive
// root when empty). account is the default of the binding's account
// param.
func Graph(base string, httpClient *http.Client, account string) Open {
	return func(ctx context.Context, slot Slot) (Provider, error) {
		if slot.Token == nil {
			return nil, nil
		}
		b := slot.Binding
		if b.Provider != mount.ProviderMicrosoft {
			return nil, fmt.Errorf("vfs: a %q binding cannot mount a Graph folder", b.Provider)
		}
		c := apiClient(slot.Token, base, "https://graph.microsoft.com/v1.0/", httpClient)
		acct, err := graphAccount(account, b.Params[mount.ParamAccount])
		if err != nil {
			return nil, err
		}
		driveID := strings.TrimSpace(b.Params[mount.ParamDriveID])
		siteID := strings.TrimSpace(b.Params[mount.ParamSiteID])
		if acct == AccountOrganization && driveID == "" && siteID == "" {
			return nil, fmt.Errorf("vfs: msgraph organization account requires siteId or driveId")
		}
		if driveID == "" {
			drivePath := "me/drive"
			if siteID != "" {
				drivePath = "sites/" + url.PathEscape(siteID) + "/drive"
			}
			var drive struct {
				ID string `json:"id"`
			}
			if err := c.Call(ctx, http.MethodGet, drivePath, url.Values{"$select": {"id"}}, nil, &drive); err != nil {
				return nil, err
			}
			if drive.ID == "" {
				return nil, errors.New("vfs: msgraph drive id missing")
			}
			driveID = drive.ID
		}
		p := &graphProvider{c: c, driveID: driveID}
		root, err := p.item(ctx, strings.TrimSpace(b.Params[mount.ParamItemID]), "")
		if err != nil {
			return nil, err
		}
		if root.Folder == nil {
			return nil, errors.New("vfs: msgraph itemId is not a folder")
		}
		root.Name = "."
		p.root = root
		return p, nil
	}
}

// graphProvider is a Graph folder, root, resolved when it opens.
type graphProvider struct {
	c       rest.Client
	driveID string
	root    graphItem
}

func graphAccount(factory, param string) (string, error) {
	raw := strings.ToLower(strings.TrimSpace(param))
	if raw == "" {
		raw = strings.ToLower(strings.TrimSpace(factory))
	}
	switch raw {
	case "", AccountOrganization:
		return AccountOrganization, nil
	case AccountPersonal:
		return AccountPersonal, nil
	default:
		return "", fmt.Errorf("vfs: msgraph account %q is not organization or personal", raw)
	}
}

// graphItem is the driveItem JSON. A package (OneNote) has a type and no
// file facet.
type graphItem struct {
	ID                   string    `json:"id"`
	Name                 string    `json:"name"`
	Size                 int64     `json:"size"`
	CTag                 string    `json:"cTag"`
	LastModifiedDateTime time.Time `json:"lastModifiedDateTime"`
	Folder               *struct{} `json:"folder"`
	File                 *struct {
		MimeType string `json:"mimeType"`
	} `json:"file"`
	Package *struct {
		Type string `json:"type"`
	} `json:"package"`
}

// mime is the item's MIME type, or its package type. A folder and an item
// with neither (a shortcut) have none.
func (d graphItem) mime() string {
	mime := ""
	switch {
	case d.File != nil:
		mime = d.File.MimeType
	case d.Package != nil:
		mime = d.Package.Type
	}
	return mime
}

// itemPath is the driveItem path for itemID ("" is the drive root),
// or for rel under it when rel is not empty.
func (p *graphProvider) itemPath(itemID, rel string) string {
	out := "drives/" + url.PathEscape(p.driveID) + "/root"
	if itemID != "" {
		out = "drives/" + url.PathEscape(p.driveID) + "/items/" + url.PathEscape(itemID)
	}
	if rel == "" {
		return out
	}
	parts := strings.Split(rel, "/")
	for i, part := range parts {
		parts[i] = url.PathEscape(part)
	}
	return out + ":/" + strings.Join(parts, "/")
}

// item is the item at rel under itemID.
func (p *graphProvider) item(ctx context.Context, itemID, rel string) (graphItem, error) {
	var d graphItem
	err := p.c.Call(ctx, http.MethodGet, p.itemPath(itemID, rel), url.Values{"$select": {graphItemFields}}, nil, &d)
	return d, err
}

func (p *graphProvider) resolve(ctx context.Context, rel string) (graphItem, error) {
	if rel == "" {
		return p.root, nil
	}
	return p.item(ctx, p.root.ID, rel)
}

func graphFileInfo(item graphItem) FileInfo {
	if item.Folder != nil {
		return FileInfo{Name: item.Name, ModTime: item.LastModifiedDateTime.UTC(), IsDir: true}
	}
	return FileInfo{
		Name:      item.Name,
		Size:      item.Size,
		ModTime:   item.LastModifiedDateTime.UTC(),
		MediaType: mediaTypeOf(item.mime(), item.Name, nil),
		Version:   item.CTag,
	}
}

func (p *graphProvider) Stat(ctx context.Context, name string) (FileInfo, error) {
	item, err := p.resolve(ctx, name)
	if err != nil {
		return FileInfo{}, err
	}
	return graphFileInfo(item), nil
}

// Open implements Provider. An item with no MIME type (a shortcut) has no
// content and no codec. Graph answers a read with a redirect to a
// pre-authenticated download URL; the client follows it and drops the
// bearer token when the host changes.
func (p *graphProvider) Open(ctx context.Context, name string) (File, error) {
	item, err := p.resolve(ctx, name)
	switch {
	case err != nil:
		return nil, err
	case item.Folder != nil:
		return nil, fmt.Errorf("%w: %s", ErrIsDir, name)
	case item.mime() == "":
		return nil, ErrNoCodec
	}
	return &remoteFile{info: graphFileInfo(item), fetch: func(ctx context.Context, off, n int64) (io.ReadCloser, error) {
		res, err := p.c.Media(ctx, p.itemPath(item.ID, "")+"/content", nil, http.Header{"Range": {httprange.Header(off, n)}}) //nolint:bodyclose // httprange.Body returns the body or closes it
		if err != nil {
			return nil, err
		}
		return httprange.Body(res, off, n)
	}}, nil
}

// ReadDir implements Provider. It follows @odata.nextLink, which carries
// the query, to the last page.
func (p *graphProvider) ReadDir(ctx context.Context, name string) ([]DirEntry, error) {
	item, err := p.resolve(ctx, name)
	if err != nil {
		return nil, err
	}
	if item.Folder == nil {
		return nil, ErrNotDir
	}
	var out []DirEntry
	next, q := p.itemPath(item.ID, "")+"/children", url.Values{"$select": {graphItemFields}}
	for next != "" {
		var page struct {
			Value    []graphItem `json:"value"`
			NextLink string      `json:"@odata.nextLink"`
		}
		if err := p.c.Call(ctx, http.MethodGet, next, q, nil, &page); err != nil {
			return nil, err
		}
		for _, k := range page.Value {
			out = append(out, DirEntry{Name: k.Name, IsDir: k.Folder != nil})
		}
		next, q = page.NextLink, nil
	}
	return out, nil
}

// Remove implements Provider: the item, or the folder with nothing in it,
// goes to the recycle bin.
func (p *graphProvider) Remove(ctx context.Context, name string) error {
	item, err := p.resolve(ctx, name)
	if err != nil {
		return err
	}
	if item.Folder != nil {
		var page struct{ Value []graphItem }
		if err := p.c.Call(ctx, http.MethodGet, p.itemPath(item.ID, "")+"/children", url.Values{"$select": {"id"}, "$top": {"1"}}, nil, &page); err != nil {
			return err
		}
		if len(page.Value) > 0 {
			return ErrNotEmpty
		}
	}
	return p.c.Call(ctx, http.MethodDelete, p.itemPath(item.ID, ""), nil, nil, nil)
}

func (p *graphProvider) MkdirAll(ctx context.Context, name string) error {
	_, err := p.mkdirs(ctx, name)
	return err
}

// mkdirs makes every missing folder of rel, a path under the root, and
// returns the last. A name another client took meanwhile is ErrExist.
func (p *graphProvider) mkdirs(ctx context.Context, rel string) (graphItem, error) {
	return mkdirs(ctx, p.root, rel,
		func(ctx context.Context, parent graphItem, name string) (graphItem, bool, error) {
			child, err := p.item(ctx, parent.ID, name)
			return child, child.Folder != nil, err
		},
		func(ctx context.Context, parent graphItem, name string) (graphItem, error) {
			folder := struct {
				Name     string   `json:"name"`
				Folder   struct{} `json:"folder"`
				Conflict string   `json:"@microsoft.graph.conflictBehavior"`
			}{Name: name, Conflict: "fail"}
			var d graphItem
			err := p.c.Call(ctx, http.MethodPost, p.itemPath(parent.ID, "")+"/children", nil, folder, &d)
			return d, err
		})
}

// Put implements Provider with one simple upload of the whole file (Graph
// takes up to 250 MB; vfs writes at most MaxReadFileBytes). A new file's
// missing folders are made first.
func (p *graphProvider) Put(ctx context.Context, name string, body []byte) error {
	target := ""
	item, err := p.resolve(ctx, name)
	switch {
	case err == nil:
		target = p.itemPath(item.ID, "") + "/content"
	case !errors.Is(err, ErrNotExist):
		return err
	default:
		dir, leaf := path.Split(name)
		parent, err := p.mkdirs(ctx, strings.TrimSuffix(dir, "/"))
		if err != nil {
			return err
		}
		target = p.itemPath(parent.ID, leaf) + ":/content"
	}
	return p.c.Send(ctx, http.MethodPut, target, nil, octetStream, body, nil)
}
