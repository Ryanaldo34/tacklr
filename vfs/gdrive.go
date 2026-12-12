package vfs

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ryanaldo34/tacklr/internal/rest"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

const (
	driveMetaFields       = "id,name,mimeType,modifiedTime,size,shortcutDetails,version,md5Checksum"
	driveListFields       = "nextPageToken,files(" + driveMetaFields + ")"
	mimeGoogleDocument    = "application/vnd.google-apps.document"
	mimeGoogleSpreadsheet = "application/vnd.google-apps.spreadsheet"
	mimeGoogleFolder      = "application/vnd.google-apps.folder"
	mimeGoogleShortcut    = "application/vnd.google-apps.shortcut"
)

// Drive opens a user's Google Drive folder through the Drive v3, Docs and
// Sheets REST APIs, which authenticate with the slot's Token: an unbound
// member is skipped, and a binding of another provider fails. base is the
// root of all three APIs ("" for Google's own); httpClient nil is
// http.DefaultClient. The binding's folderId names the folder, My Drive
// when it is empty; it must be a folder the user can reach. A native
// Google Doc or Sheet reads as the JSON of the Docs or Sheets API.
func Drive(base string, httpClient *http.Client) Open {
	return func(ctx context.Context, slot Slot) (Provider, error) {
		if slot.Token == nil {
			return nil, nil
		}
		if slot.Binding.Provider != mount.ProviderGoogleDrive {
			return nil, fmt.Errorf("vfs: a %q binding cannot mount a Drive folder", slot.Binding.Provider)
		}
		p := &driveProvider{
			folders: map[string]driveFile{},
			drive:   apiClient(slot.Token, base, "https://www.googleapis.com/", httpClient),
			docs:    apiClient(slot.Token, base, "https://docs.googleapis.com/", httpClient),
			sheets:  apiClient(slot.Token, base, "https://sheets.googleapis.com/", httpClient),
		}
		root, err := p.getMeta(ctx, cmp.Or(slot.Binding.Params[mount.ParamFolderID], "root"))
		if err == nil {
			root, err = p.follow(ctx, root)
		}
		if err == nil && root.MimeType != mimeGoogleFolder {
			err = fmt.Errorf("%w: gdrive folderId is not a folder", ErrNotDir)
		}
		if err != nil {
			return nil, err
		}
		root.Name = "."
		p.root = root
		return p, nil
	}
}

// driveProvider is a Drive folder, root, resolved when it opens. It
// keeps the folders it walked by path, so a path in a folder it knows
// takes one lookup; its Remove drops what it removed.
type driveProvider struct {
	drive, docs, sheets rest.Client
	root                driveFile

	mu      sync.Mutex
	folders map[string]driveFile
}

// codecs are the codecs of Drive's native Google Docs and Sheets.
func (p *driveProvider) codecs() []Codec {
	return []Codec{docsCodec{}, sheetsCodec{}}
}

// driveQuery is q plus supportsAllDrives, which every Drive call sends.
func driveQuery(q url.Values) url.Values {
	q.Set("supportsAllDrives", "true")
	return q
}

func driveFilePath(id string) string {
	return "drive/v3/files/" + url.PathEscape(id)
}

func (p *driveProvider) getMeta(ctx context.Context, id string) (driveFile, error) {
	var f driveFile
	err := p.drive.Call(ctx, http.MethodGet, driveFilePath(id), driveQuery(url.Values{"fields": {driveMetaFields}}), nil, &f)
	return f, err
}

// list is the files of the Drive query q, page by page: all of them when
// limit is 0, else at least the first limit, or all when there are fewer.
func (p *driveProvider) list(ctx context.Context, q string, limit int) ([]driveFile, error) {
	query := driveQuery(url.Values{
		"q":                         {q},
		"fields":                    {driveListFields},
		"includeItemsFromAllDrives": {"true"},
		"pageSize":                  {strconv.Itoa(cmp.Or(limit, 1000))},
	})
	var out []driveFile
	for {
		var page driveFileList
		if err := p.drive.Call(ctx, http.MethodGet, "drive/v3/files", query, nil, &page); err != nil {
			return nil, err
		}
		for _, f := range page.Files {
			out = append(out, *f)
		}
		if page.NextPageToken == "" || (limit > 0 && len(out) >= limit) {
			return out, nil
		}
		query.Set("pageToken", page.NextPageToken)
	}
}

// driveQEscaper escapes a string in a Drive query.
var driveQEscaper = strings.NewReplacer(`\`, `\\`, `'`, `\'`)

// lookupChild is the one child of parentID called name, through its
// shortcut when follow is set. It lists only the children with that name.
func (p *driveProvider) lookupChild(ctx context.Context, parentID, name string, follow bool) (driveFile, error) {
	kids, err := p.list(ctx, fmt.Sprintf("'%s' in parents and name = '%s' and trashed = false", driveQEscaper.Replace(parentID), driveQEscaper.Replace(name)), 2)
	switch {
	case err != nil:
		return driveFile{}, err
	case len(kids) == 0:
		return driveFile{}, ErrNotExist
	case len(kids) > 1:
		return driveFile{}, fmt.Errorf("%w: %q", ErrAmbiguous, name)
	case follow:
		return p.follow(ctx, kids[0])
	}
	return kids[0], nil
}

func isGoogleNativeFile(mime string) bool {
	return strings.HasPrefix(mime, "application/vnd.google-apps.") &&
		mime != mimeGoogleFolder && mime != mimeGoogleShortcut
}

// follow is f, or the file its shortcut names under f's name, up to four
// shortcuts deep.
func (p *driveProvider) follow(ctx context.Context, f driveFile) (driveFile, error) {
	name := f.Name
	for depth := 0; f.MimeType == mimeGoogleShortcut; depth++ {
		if depth == 4 || f.ShortcutDetails == nil || f.ShortcutDetails.TargetID == "" {
			return driveFile{}, ErrNotExist
		}
		next, err := p.getMeta(ctx, f.ShortcutDetails.TargetID)
		if err != nil {
			return driveFile{}, err
		}
		next.Name = name
		f = next
	}
	return f, nil
}

// walk is the file at rel. It follows the shortcuts of the folders on the
// way, and of the file itself when followLast is set. It starts from the
// deepest folder on the way that it knows, and keeps the folders it finds.
func (p *driveProvider) walk(ctx context.Context, rel string, followLast bool) (driveFile, error) {
	if rel == "" {
		return p.root, nil
	}
	parts := strings.Split(rel, "/")
	cur, i := p.root, len(parts)-1
	p.mu.Lock()
	for ; i > 0; i-- {
		if f, ok := p.folders[strings.Join(parts[:i], "/")]; ok {
			cur = f
			break
		}
	}
	p.mu.Unlock()
	for ; i < len(parts); i++ {
		if cur.MimeType != mimeGoogleFolder {
			return driveFile{}, ErrNotExist
		}
		child, err := p.lookupChild(ctx, cur.ID, parts[i], followLast || i < len(parts)-1)
		if err != nil {
			return driveFile{}, err
		}
		cur = child
		if cur.MimeType == mimeGoogleFolder {
			p.mu.Lock()
			p.folders[strings.Join(parts[:i+1], "/")] = cur
			p.mu.Unlock()
		}
	}
	return cur, nil
}

func driveFileInfo(f driveFile) FileInfo {
	if f.MimeType == mimeGoogleFolder {
		return FileInfo{Name: f.Name, ModTime: f.ModifiedTime, IsDir: true}
	}
	version := ""
	if f.Version != 0 {
		version = strconv.FormatInt(f.Version, 10)
	}
	return FileInfo{
		Name:      f.Name,
		Size:      f.Size,
		ModTime:   f.ModifiedTime,
		MediaType: mediaTypeOf(f.MimeType, f.Name, nil),
		Version:   cmp.Or(f.MD5Checksum, version),
	}
}

// Stat implements Provider.
func (p *driveProvider) Stat(ctx context.Context, name string) (FileInfo, error) {
	f, err := p.walk(ctx, name, true)
	if err != nil {
		return FileInfo{}, err
	}
	return driveFileInfo(f), nil
}

// Open implements Provider. A native Google Doc or Sheet opens as the
// JSON of the Docs or Sheets API, which its codec reads. Other native
// files have no codec.
func (p *driveProvider) Open(ctx context.Context, name string) (File, error) {
	f, err := p.walk(ctx, name, true)
	if err != nil {
		return nil, err
	}
	info := driveFileInfo(f)
	switch {
	case info.IsDir:
		return nil, fmt.Errorf("%w: %s", ErrIsDir, name)
	case !isGoogleNativeFile(f.MimeType):
		return &remoteFile{info: info, fetch: func(ctx context.Context, off, n int64) (io.ReadCloser, error) {
			res, err := p.drive.Media(ctx, driveFilePath(f.ID), driveQuery(url.Values{"alt": {"media"}}), http.Header{"Range": {rangeHeader(off, n)}}) //nolint:bodyclose // rangeBody returns the body or closes it
			if err != nil {
				return nil, err
			}
			return rangeBody(res, off, n)
		}}, nil
	}
	data, err := p.native(ctx, f)
	if err != nil {
		return nil, err
	}
	info.Size = int64(len(data))
	return memFile{data: data, info: info}, nil
}

// native is the Docs or Sheets API JSON of a Google Doc or Sheet. Other
// native files have no codec.
func (p *driveProvider) native(ctx context.Context, f driveFile) ([]byte, error) {
	var c rest.Client
	var get string
	var q url.Values
	switch f.MimeType {
	case mimeGoogleDocument:
		c, get, q = p.docs, "v1/documents/", url.Values{"includeTabsContent": {"true"}}
	case mimeGoogleSpreadsheet:
		c, get, q = p.sheets, "v4/spreadsheets/", url.Values{"includeGridData": {"true"}, "fields": {"sheets(properties.title,data(startRow,startColumn,rowData.values(userEnteredValue.formulaValue,formattedValue)))"}}
	default:
		return nil, ErrNoCodec
	}
	res, err := c.Media(ctx, get+url.PathEscape(f.ID), q, nil)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	return readAll(res.Body)
}

// ReadDir implements Provider. A shortcut to a folder lists as a
// directory.
func (p *driveProvider) ReadDir(ctx context.Context, name string) ([]DirEntry, error) {
	f, err := p.walk(ctx, name, true)
	if err != nil {
		return nil, err
	}
	if f.MimeType != mimeGoogleFolder {
		return nil, ErrNotDir
	}
	kids, err := p.list(ctx, fmt.Sprintf("'%s' in parents and trashed = false", driveQEscaper.Replace(f.ID)), 0)
	if err != nil {
		return nil, err
	}
	out := make([]DirEntry, 0, len(kids))
	for _, k := range kids {
		dir := k.MimeType == mimeGoogleFolder || k.ShortcutDetails != nil && k.ShortcutDetails.TargetMimeType == mimeGoogleFolder
		out = append(out, DirEntry{Name: k.Name, IsDir: dir})
	}
	return out, nil
}

// Remove implements Provider: the file, or the folder with nothing in
// it, goes to the Drive trash. It does not follow shortcuts.
func (p *driveProvider) Remove(ctx context.Context, name string) error {
	f, err := p.walk(ctx, name, false)
	if err != nil {
		return err
	}
	if f.MimeType == mimeGoogleFolder {
		kids, err := p.list(ctx, fmt.Sprintf("'%s' in parents and trashed = false", driveQEscaper.Replace(f.ID)), 1)
		if err != nil {
			return err
		}
		if len(kids) > 0 {
			return ErrNotEmpty
		}
	}
	if err := p.drive.Call(ctx, http.MethodPatch, driveFilePath(f.ID), driveQuery(url.Values{}), driveFile{Trashed: true}, nil); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	for k := range p.folders {
		if k == name || strings.HasPrefix(k, name+"/") {
			delete(p.folders, k)
		}
	}
	return nil
}

// MkdirAll implements Provider.
func (p *driveProvider) MkdirAll(ctx context.Context, name string) error {
	_, err := p.mkdirs(ctx, name)
	return err
}

// mkdirs makes every missing folder of rel, a path under the root, and
// returns the last.
func (p *driveProvider) mkdirs(ctx context.Context, rel string) (driveFile, error) {
	return mkdirs(ctx, p.root, rel,
		func(ctx context.Context, parent driveFile, name string) (driveFile, bool, error) {
			child, err := p.lookupChild(ctx, parent.ID, name, true)
			return child, child.MimeType == mimeGoogleFolder, err
		},
		func(ctx context.Context, parent driveFile, name string) (driveFile, error) {
			var f driveFile
			err := p.drive.Call(ctx, http.MethodPost, "drive/v3/files", driveQuery(url.Values{"fields": {driveMetaFields}}),
				driveFile{Name: name, MimeType: mimeGoogleFolder, Parents: []string{parent.ID}}, &f)
			return f, err
		})
}

// Put implements Provider. A native Google file takes no bytes. A new
// file's missing folders are made first.
func (p *driveProvider) Put(ctx context.Context, rel string, body []byte) error {
	f, err := p.walk(ctx, rel, true)
	switch {
	case err == nil && isGoogleNativeFile(f.MimeType):
		return ErrNotSupported
	case err == nil:
		return p.upload(ctx, http.MethodPatch, "upload/"+driveFilePath(f.ID), driveFile{}, mediaTypeOf(f.MimeType, f.Name, nil), body)
	case !errors.Is(err, ErrNotExist):
		return err
	}
	dir, leaf := path.Split(rel)
	parent, err := p.mkdirs(ctx, strings.TrimSuffix(dir, "/"))
	if err != nil {
		return err
	}
	media := mediaTypeOf("", leaf, nil)
	return p.upload(ctx, http.MethodPost, "upload/drive/v3/files", driveFile{Name: leaf, MimeType: media, Parents: []string{parent.ID}}, media, body)
}

// upload sends meta and media as one multipart/related upload.
func (p *driveProvider) upload(ctx context.Context, method, path string, meta driveFile, mediaMIME string, media []byte) error {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	part, _ := mw.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/json; charset=UTF-8"}})
	_, _ = part.Write(rest.Encode(meta))
	part, _ = mw.CreatePart(textproto.MIMEHeader{"Content-Type": {mediaMIME}})
	_, _ = part.Write(media)
	_ = mw.Close()
	return p.drive.Send(ctx, method, path, driveQuery(url.Values{"uploadType": {"multipart"}}), "multipart/related; boundary="+mw.Boundary(), body.Bytes(), nil)
}

// driveFile is a Drive v3 file or folder.
type driveFile struct {
	ID              string         `json:"id,omitempty"`
	Name            string         `json:"name,omitempty"`
	MimeType        string         `json:"mimeType,omitempty"`
	Size            int64          `json:"size,omitempty,string"`
	Version         int64          `json:"version,omitempty,string"`
	MD5Checksum     string         `json:"md5Checksum,omitempty"`
	ModifiedTime    time.Time      `json:"modifiedTime,omitzero"`
	ShortcutDetails *driveShortcut `json:"shortcutDetails,omitempty"`
	Parents         []string       `json:"parents,omitempty"`
	Trashed         bool           `json:"trashed,omitempty"`
}

// driveShortcut is the target of a shortcut file.
type driveShortcut struct {
	TargetID       string `json:"targetId,omitempty"`
	TargetMimeType string `json:"targetMimeType,omitempty"`
}

// driveFileList is one page of files.list.
type driveFileList struct {
	NextPageToken string       `json:"nextPageToken,omitempty"`
	Files         []*driveFile `json:"files,omitempty"`
}
