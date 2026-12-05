package vfs

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ryanaldo34/tacklr/internal/google"
	"github.com/ryanaldo34/tacklr/internal/google/drive"
	"github.com/ryanaldo34/tacklr/internal/rest"
	"github.com/ryanaldo34/tacklr/vfs/internal/httprange"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

const (
	driveMetaFields = "id,name,mimeType,modifiedTime,size,shortcutDetails,version,md5Checksum"
	driveListFields = "nextPageToken,files(" + driveMetaFields + ")"
)

// Drive opens a Google Drive folder through the Drive v3, Docs and Sheets
// REST APIs, which authenticate with holder (required). base is the root
// of all three APIs ("" for Google's own); httpClient nil is
// http.DefaultClient. The binding's folderId names the folder, My Drive
// when it is empty; it must be a folder the user can reach. A native Google
// Doc or Sheet reads as the JSON of the Docs or Sheets API.
func Drive(holder *TokenHolder, base string, httpClient *http.Client) Open {
	clients := driveProvider{
		drive:  apiClient(holder, base, "https://www.googleapis.com/", httpClient),
		docs:   apiClient(holder, base, "https://docs.googleapis.com/", httpClient),
		sheets: apiClient(holder, base, "https://sheets.googleapis.com/", httpClient),
	}
	return func(ctx context.Context, _ string, b mount.Binding) (Provider, error) {
		p := clients
		p.cache = newFIFO[[]byte](32)
		root, err := p.getMeta(ctx, cmp.Or(strings.TrimSpace(b.Params[mount.ParamFolderID]), "root"))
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
		return &p, nil
	}
}

// driveProvider is a Drive folder, root, resolved when it opens. cache
// keeps the bytes of native files per modification time.
type driveProvider struct {
	drive, docs, sheets rest.Client
	root                drive.File
	cache               *fifo[[]byte]
}

// codecs are the codecs of Drive's native Google Docs and Sheets.
func (p *driveProvider) codecs() []Codec {
	return []Codec{DocsCodec{}, SheetsCodec{}}
}

// driveQuery is q plus supportsAllDrives, which every Drive call sends.
func driveQuery(q url.Values) url.Values {
	q.Set("supportsAllDrives", "true")
	return q
}

func driveFilePath(id string) string {
	return "drive/v3/files/" + url.PathEscape(id)
}

func (p *driveProvider) getMeta(ctx context.Context, id string) (drive.File, error) {
	var f drive.File
	err := p.drive.Call(ctx, http.MethodGet, driveFilePath(id), driveQuery(url.Values{"fields": {driveMetaFields}}), nil, &f)
	return f, err
}

// list is every file of the Drive query q, page by page.
func (p *driveProvider) list(ctx context.Context, q string, pageSize int) ([]drive.File, error) {
	query := driveQuery(url.Values{
		"q":                         {q},
		"fields":                    {driveListFields},
		"includeItemsFromAllDrives": {"true"},
		"pageSize":                  {strconv.Itoa(pageSize)},
	})
	var out []drive.File
	for {
		var page drive.FileList
		if err := p.drive.Call(ctx, http.MethodGet, "drive/v3/files", query, nil, &page); err != nil {
			return nil, err
		}
		for _, f := range page.Files {
			out = append(out, *f)
		}
		if page.NextPageToken == "" {
			return out, nil
		}
		query.Set("pageToken", page.NextPageToken)
	}
}

func escapeDriveQ(id string) string {
	id = strings.ReplaceAll(id, `\`, `\\`)
	return strings.ReplaceAll(id, `'`, `\'`)
}

// lookupChild is the one child of parentID called name, through its
// shortcut when follow is set. It lists only the children with that name.
func (p *driveProvider) lookupChild(ctx context.Context, parentID, name string, follow bool) (drive.File, error) {
	kids, err := p.list(ctx, fmt.Sprintf("'%s' in parents and name = '%s' and trashed = false", escapeDriveQ(parentID), escapeDriveQ(name)), 100)
	switch {
	case err != nil:
		return drive.File{}, err
	case len(kids) == 0:
		return drive.File{}, ErrNotExist
	case len(kids) > 1:
		return drive.File{}, fmt.Errorf("%w: %q", ErrAmbiguous, name)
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
func (p *driveProvider) follow(ctx context.Context, f drive.File) (drive.File, error) {
	name := f.Name
	for depth := 0; f.MimeType == mimeGoogleShortcut; depth++ {
		if depth == 4 || f.ShortcutDetails == nil || f.ShortcutDetails.TargetID == "" {
			return drive.File{}, ErrNotExist
		}
		next, err := p.getMeta(ctx, f.ShortcutDetails.TargetID)
		if err != nil {
			return drive.File{}, err
		}
		next.Name = name
		f = next
	}
	return f, nil
}

// walk is the file at rel. It follows the shortcuts of the folders on the
// way, and of the file itself when followLast is set.
func (p *driveProvider) walk(ctx context.Context, rel string, followLast bool) (drive.File, error) {
	cur := p.root
	if rel == "" {
		return cur, nil
	}
	parts := strings.Split(rel, "/")
	for i, part := range parts {
		if cur.MimeType != mimeGoogleFolder {
			return drive.File{}, ErrNotExist
		}
		child, err := p.lookupChild(ctx, cur.ID, part, followLast || i < len(parts)-1)
		if err != nil {
			return drive.File{}, err
		}
		cur = child
	}
	return cur, nil
}

func driveFileInfo(f drive.File) FileInfo {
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
		return newRemoteFile(ctx, info, func(ctx context.Context, off, n int64) (io.ReadCloser, error) {
			h := http.Header{}
			if r := httprange.Header(off, n); r != "" {
				h.Set("Range", r)
			}
			res, err := p.drive.Media(ctx, driveFilePath(f.ID), driveQuery(url.Values{"alt": {"media"}}), h) //nolint:bodyclose // httprange.Body returns the body or closes it
			if err != nil {
				return nil, err
			}
			return httprange.Body(res, off, n)
		}), nil
	}
	data, err := p.native(ctx, f)
	if err != nil {
		return nil, err
	}
	info.Size = int64(len(data))
	return memFile{Reader: bytes.NewReader(data), info: info}, nil
}

// native is the Docs or Sheets API JSON of a Google Doc or Sheet, kept per
// modification time. Other native files have no codec.
func (p *driveProvider) native(ctx context.Context, f drive.File) ([]byte, error) {
	var c rest.Client
	var get string
	var q url.Values
	switch f.MimeType {
	case mimeGoogleDocument:
		c, get, q = p.docs, "v1/documents/", url.Values{"includeTabsContent": {"true"}}
	case mimeGoogleSpreadsheet:
		c, get, q = p.sheets, "v4/spreadsheets/", url.Values{"includeGridData": {"true"}, "fields": {"sheets.properties,sheets.data,namedRanges"}}
	default:
		return nil, ErrNoCodec
	}
	return p.cache.load(f.ID+"\x00"+f.ModifiedTime.UTC().Format(time.RFC3339Nano), func() ([]byte, error) {
		res, err := c.Media(ctx, get+url.PathEscape(f.ID), q, nil)
		if err != nil {
			return nil, err
		}
		defer res.Body.Close()
		return readAll(res.Body, res.ContentLength)
	})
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
	kids, err := p.list(ctx, fmt.Sprintf("'%s' in parents and trashed = false", escapeDriveQ(f.ID)), 1000)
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

// Remove implements Provider: the file goes to the Drive trash. It does
// not follow shortcuts.
func (p *driveProvider) Remove(ctx context.Context, name string) error {
	f, err := p.walk(ctx, name, false)
	if err != nil {
		return err
	}
	return p.drive.Call(ctx, http.MethodPatch, driveFilePath(f.ID), driveQuery(url.Values{}), drive.File{Trashed: true}, nil)
}

// MkdirAll implements Provider.
func (p *driveProvider) MkdirAll(ctx context.Context, name string) error {
	_, err := p.mkdirs(ctx, name)
	return err
}

// mkdirs makes every missing folder of rel, a path under the root, and
// returns the last.
func (p *driveProvider) mkdirs(ctx context.Context, rel string) (drive.File, error) {
	return mkdirs(ctx, p.root, rel,
		func(ctx context.Context, parent drive.File, name string) (drive.File, bool, error) {
			child, err := p.lookupChild(ctx, parent.ID, name, true)
			return child, child.MimeType == mimeGoogleFolder, err
		},
		func(ctx context.Context, parent drive.File, name string) (drive.File, error) {
			var f drive.File
			err := p.drive.Call(ctx, http.MethodPost, "drive/v3/files", driveQuery(url.Values{"fields": {driveMetaFields}}),
				drive.File{Name: name, MimeType: mimeGoogleFolder, Parents: []string{parent.ID}}, &f)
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
		return google.Upload(ctx, p.drive, http.MethodPatch, "upload/"+driveFilePath(f.ID), driveQuery(url.Values{}), drive.File{}, mediaTypeOf(f.MimeType, f.Name, nil), body, nil)
	case !errors.Is(err, ErrNotExist):
		return err
	}
	dir, leaf := path.Split(rel)
	parent, err := p.mkdirs(ctx, strings.TrimSuffix(dir, "/"))
	if err != nil {
		return err
	}
	media := mediaTypeOf("", leaf, nil)
	return google.Upload(ctx, p.drive, http.MethodPost, "upload/drive/v3/files", driveQuery(url.Values{}), drive.File{Name: leaf, MimeType: media, Parents: []string{parent.ID}}, media, body, nil)
}

// fifo is a mutexed insertion-order cache (not a promoting LRU).
type fifo[T any] struct {
	mu    sync.Mutex
	cap   int
	keys  []string
	items map[string]T
}

func newFIFO[T any](n int) *fifo[T] {
	return &fifo[T]{cap: n, items: make(map[string]T)}
}

// load is the value for key, from c or else from fetch, which c then
// keeps. A new key evicts the oldest key when c is full; two loads of one
// key at once keep it twice, and it is evicted with its first.
func (c *fifo[T]) load(key string, fetch func() (T, error)) (T, error) {
	c.mu.Lock()
	v, ok := c.items[key]
	c.mu.Unlock()
	if ok {
		return v, nil
	}
	v, err := fetch()
	if err != nil {
		return v, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.keys) >= c.cap {
		delete(c.items, c.keys[0])
		c.keys = c.keys[1:]
	}
	c.keys = append(c.keys, key)
	c.items[key] = v
	return v, nil
}
