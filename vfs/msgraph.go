package vfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// GraphAPI is the OneDrive/SharePoint subset the provider uses.
// NewMicrosoftGraph implements it over the Graph REST API (no Microsoft SDK).
type GraphAPI interface {
	// ResolveRoot is the drive and folder a binding opens: driveID, else the
	// drive of siteID, else the user's own drive (/me/drive). An empty
	// itemID is the drive root. It fails when the item is not a folder.
	ResolveRoot(ctx context.Context, driveID, itemID, siteID string) (driveIDOut, itemIDOut string, err error)
	GetItem(ctx context.Context, driveID, itemID string) (GraphItem, error)
	GetByPath(ctx context.Context, driveID, itemID, rel string) (GraphItem, error)
	ListChildren(ctx context.Context, driveID, itemID string) ([]GraphItem, error)
	// GetContent opens n bytes of the item's content from off. n < 0 opens
	// the whole item (off is 0); n is never 0.
	GetContent(ctx context.Context, driveID, itemID string, off, n int64) (io.ReadCloser, error)
	PutContent(ctx context.Context, driveID, itemID, name, parentID string, r io.Reader, size int64) (GraphItem, error)
	CreateFolder(ctx context.Context, driveID, parentID, name string) (GraphItem, error)
	Delete(ctx context.Context, driveID, itemID string) error
}

// GraphItem is one Graph file or folder (IDs stay inside the provider).
type GraphItem struct {
	ID, Name, Mime, ParentID string
	Size                     int64
	IsDir                    bool
	LastModified             time.Time
	CTag                     string // changes only when the content changes
}

// Graph opens OneDrive / SharePoint. api is a NewMicrosoftGraph result or
// another GraphAPI.
func Graph(api GraphAPI, account string) Open {
	return func(ctx context.Context, _ string, b mount.Binding) (Provider, error) {
		acct, err := graphAccount(account, b.Params[mount.ParamAccount])
		if err != nil {
			return nil, err
		}
		driveID := strings.TrimSpace(b.Params[mount.ParamDriveID])
		itemID := strings.TrimSpace(b.Params[mount.ParamItemID])
		siteID := strings.TrimSpace(b.Params[mount.ParamSiteID])
		if acct == AccountOrganization && driveID == "" && siteID == "" {
			return nil, fmt.Errorf("vfs: msgraph organization account requires siteId or driveId")
		}
		driveID, itemID, err = api.ResolveRoot(ctx, driveID, itemID, siteID)
		if err != nil {
			return nil, err
		}
		return &graphProvider{api: api, driveID: driveID, rootID: itemID}, nil
	}
}

type graphProvider struct {
	api     GraphAPI
	driveID string
	rootID  string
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

func (*graphProvider) userOwned() {}

func (p *graphProvider) resolve(ctx context.Context, rel string) (GraphItem, error) {
	if rel == "" {
		root, err := p.api.GetItem(ctx, p.driveID, p.rootID)
		if err != nil {
			return GraphItem{}, err
		}
		root.Name = "."
		root.IsDir = true
		return root, nil
	}
	return p.api.GetByPath(ctx, p.driveID, p.rootID, rel)
}

func graphFileInfo(item GraphItem) FileInfo {
	mt := ""
	if !item.IsDir {
		mt = mediaTypeOf(item.Mime, item.Name, nil)
	}
	mode := fs.FileMode(0o644)
	if item.IsDir {
		mode = fs.ModeDir | 0o755
	}
	return FileInfo{
		Name:      item.Name,
		Size:      item.Size,
		Mode:      mode,
		ModTime:   item.LastModified,
		IsDir:     item.IsDir,
		MediaType: mt,
		Version:   graphVersion(item),
	}
}

// graphVersion is the item's cTag. Folders have no version.
func graphVersion(item GraphItem) string {
	if item.IsDir {
		return ""
	}
	return item.CTag
}

func (p *graphProvider) Stat(ctx context.Context, name string) (FileInfo, error) {
	item, err := p.resolve(ctx, name)
	if err != nil {
		return FileInfo{}, err
	}
	return graphFileInfo(item), nil
}

// Open implements Provider. An item with no MIME type (OneNote, Loop, a
// shortcut) has no content and no codec.
func (p *graphProvider) Open(ctx context.Context, name string) (File, error) {
	item, err := p.resolve(ctx, name)
	switch {
	case err != nil:
		return nil, err
	case item.IsDir:
		return nil, fmt.Errorf("%w: %s", ErrIsDir, name)
	case item.Mime == "":
		return nil, ErrNoCodec
	}
	return newRemoteFile(ctx, graphFileInfo(item), func(ctx context.Context, off, n int64) (io.ReadCloser, error) {
		return p.api.GetContent(ctx, p.driveID, item.ID, off, n)
	}), nil
}

func (p *graphProvider) ReadDir(ctx context.Context, name string) ([]DirEntry, error) {
	item, err := p.resolve(ctx, name)
	if err != nil {
		return nil, err
	}
	if !item.IsDir {
		return nil, ErrNotDir
	}
	kids, err := p.api.ListChildren(ctx, p.driveID, item.ID)
	if err != nil {
		return nil, err
	}
	out := make([]DirEntry, 0, len(kids))
	for _, k := range kids {
		typ := fs.FileMode(0)
		if k.IsDir {
			typ = fs.ModeDir
		}
		out = append(out, DirEntry{Name: k.Name, IsDir: k.IsDir, Type: typ})
	}
	return out, nil
}

func (p *graphProvider) Remove(ctx context.Context, name string) error {
	item, err := p.resolve(ctx, name)
	if err != nil {
		return err
	}
	return p.api.Delete(ctx, p.driveID, item.ID)
}

func (p *graphProvider) MkdirAll(ctx context.Context, name string) error {
	_, err := p.mkdirs(ctx, name)
	return err
}

// mkdirs makes every missing folder of rel, a path under the root, and
// returns the last.
func (p *graphProvider) mkdirs(ctx context.Context, rel string) (GraphItem, error) {
	root, err := p.api.GetItem(ctx, p.driveID, p.rootID)
	if err != nil {
		return GraphItem{}, err
	}
	return mkdirs(ctx, root, rel,
		func(ctx context.Context, parent GraphItem, name string) (GraphItem, bool, error) {
			child, err := p.api.GetByPath(ctx, p.driveID, parent.ID, name)
			return child, child.IsDir, err
		},
		func(ctx context.Context, parent GraphItem, name string) (GraphItem, error) {
			return p.api.CreateFolder(ctx, p.driveID, parent.ID, name)
		})
}

// Put implements Provider with one upload of the whole file, which a token
// refresh can send again. A new file's missing folders are made first.
func (p *graphProvider) Put(ctx context.Context, name string, body []byte) error {
	item, err := p.resolve(ctx, name)
	if err == nil {
		_, err = p.api.PutContent(ctx, p.driveID, item.ID, item.Name, item.ParentID, bytes.NewReader(body), int64(len(body)))
		return err
	}
	if !errors.Is(err, ErrNotExist) {
		return err
	}
	dir, leaf := path.Split(name)
	parent, err := p.mkdirs(ctx, strings.TrimSuffix(dir, "/"))
	if err != nil {
		return err
	}
	_, err = p.api.PutContent(ctx, p.driveID, "", leaf, parent.ID, bytes.NewReader(body), int64(len(body)))
	return err
}
