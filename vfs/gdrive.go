package vfs

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr/internal/google"
	"github.com/ryanaldo34/tacklr/internal/google/drive"
	"github.com/ryanaldo34/tacklr/internal/rest"
	"github.com/ryanaldo34/tacklr/vfs/internal/httprange"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// driveMyDriveRoot is the Google Drive alias for the caller's My Drive.
const driveMyDriveRoot = "root"

// DriveMeta is one Drive file or folder (IDs stay inside the provider).
type DriveMeta struct {
	ID         string
	Name       string
	MimeType   string
	Size       int64
	ModTime    time.Time
	Version    string
	MD5        string // content checksum; empty for folders and Google-native files
	IsDir      bool
	TargetID   string
	TargetMime string
}

// DriveFinder is a DriveAPI that can list only the children of folderID with
// one name (a Drive query), so a path resolves without listing whole
// folders. The provider uses it when the DriveAPI has it.
type DriveFinder interface {
	Find(ctx context.Context, folderID, name string) ([]DriveMeta, error)
}

// DriveAPI is the Drive subset used by the provider. Hosts pass
// NewGoogleDrive.
type DriveAPI interface {
	GetMeta(ctx context.Context, fileID string) (DriveMeta, error)
	// GetMedia opens n bytes of the file's content from off. n < 0 opens
	// the whole file (off is 0); n is never 0.
	GetMedia(ctx context.Context, fileID string, off, n int64) (io.ReadCloser, error)
	List(ctx context.Context, folderID string) ([]DriveMeta, error)
	Export(ctx context.Context, fileID, mimeType string) (io.ReadCloser, int64, error)
	PutMedia(ctx context.Context, fileID, mediaMIME string, r io.Reader, size int64) (DriveMeta, error)
	Create(ctx context.Context, parentID, name, metadataMIME, mediaMIME string, r io.Reader, size int64) (DriveMeta, error)
	Trash(ctx context.Context, fileID string) error
	Mkdir(ctx context.Context, parentID, name string) (DriveMeta, error)
}

// Drive opens a Google Drive folder. api is required (NewGoogleDrive).
// folderId and writable come from this turn's Binding.
func Drive(api DriveAPI) Open {
	return DriveWith(api, nil, nil)
}

// DriveWith is Drive plus the Docs and Sheets clients a writable mount reads
// native Google Docs and Sheets with (NewGoogleDocs, NewGoogleSheets). A
// read-only mount, or one without the client, reads their HTML export.
// The folder must be a folder the user can reach.
func DriveWith(api DriveAPI, docs, sheets NativeAPI) Open {
	return func(ctx context.Context, _ string, b mount.Binding) (Provider, error) {
		folderID := strings.TrimSpace(b.Params[mount.ParamFolderID])
		if folderID == "" {
			folderID = driveMyDriveRoot
		}
		p := &driveProvider{api: api, rootID: folderID, cache: newFIFO[[]byte](32)}
		if b.Writable {
			p.docs, p.sheets = docs, sheets
		}
		root, err := p.root(ctx)
		if err == nil && !root.dir() {
			err = fmt.Errorf("%w: gdrive folderId is not a folder", ErrNotDir)
		}
		if err != nil {
			return nil, err
		}
		return p, nil
	}
}

// driveProvider is a Drive folder. docs and sheets are set on a writable
// mount only. cache keeps the bytes of native files per modification time.
type driveProvider struct {
	api    DriveAPI
	docs   NativeAPI
	sheets NativeAPI
	rootID string
	cache  *fifo[[]byte]
}

// codecs are the codecs of Drive's native Google Docs and Sheets.
func (p *driveProvider) codecs() []Codec {
	return []Codec{DocsCodec{}, SheetsCodec{}}
}

func (*driveProvider) userOwned() {}

func (p *driveProvider) childrenNamed(ctx context.Context, parentID, name string) ([]DriveMeta, error) {
	if finder, ok := p.api.(DriveFinder); ok {
		return finder.Find(ctx, parentID, name)
	}
	return p.api.List(ctx, parentID)
}

func (m DriveMeta) dir() bool {
	return m.IsDir || m.MimeType == mimeGoogleFolder
}

func (p *driveProvider) lookupChild(ctx context.Context, parentID, name string, follow bool) (DriveMeta, error) {
	kids, err := p.childrenNamed(ctx, parentID, name)
	if err != nil {
		return DriveMeta{}, err
	}
	var found DriveMeta
	n := 0
	for _, k := range kids {
		if k.Name != name {
			continue
		}
		found = k
		n++
	}
	switch n {
	case 0:
		return DriveMeta{}, ErrNotExist
	case 1:
		if follow {
			return p.follow(ctx, found, 4)
		}
		return found, nil
	default:
		return DriveMeta{}, fmt.Errorf("%w: %q", ErrAmbiguous, name)
	}
}

func isGoogleNativeFile(mime string) bool {
	return strings.HasPrefix(mime, "application/vnd.google-apps.") &&
		mime != mimeGoogleFolder && mime != mimeGoogleShortcut
}

func (p *driveProvider) follow(ctx context.Context, meta DriveMeta, depth int) (DriveMeta, error) {
	name := meta.Name
	for meta.MimeType == mimeGoogleShortcut {
		if depth <= 0 || meta.TargetID == "" {
			return DriveMeta{}, ErrNotExist
		}
		depth--
		next, err := p.api.GetMeta(ctx, meta.TargetID)
		if err != nil {
			return DriveMeta{}, err
		}
		next.Name = name
		meta = next
	}
	return meta, nil
}

// root is the mount's folder, through a shortcut when the folder ID names
// one.
func (p *driveProvider) root(ctx context.Context) (DriveMeta, error) {
	meta, err := p.api.GetMeta(ctx, p.rootID)
	if err != nil {
		return DriveMeta{}, err
	}
	return p.follow(ctx, meta, 4)
}

// resolve is the item at rel, through any shortcut.
func (p *driveProvider) resolve(ctx context.Context, rel string) (DriveMeta, error) {
	return p.walk(ctx, rel, true)
}

// walk is the item at rel. It follows the shortcuts of the folders on the
// way, and of the item itself when followLast is set.
func (p *driveProvider) walk(ctx context.Context, rel string, followLast bool) (DriveMeta, error) {
	root, err := p.root(ctx)
	if err != nil {
		return DriveMeta{}, err
	}
	if rel == "" {
		root.Name = "."
		root.IsDir = true
		return root, nil
	}
	parentID := root.ID
	parts := strings.Split(rel, "/")
	var cur DriveMeta
	for i, part := range parts {
		child, err := p.lookupChild(ctx, parentID, part, followLast || i < len(parts)-1)
		if err != nil {
			return DriveMeta{}, err
		}
		if i < len(parts)-1 && !child.dir() {
			return DriveMeta{}, ErrNotExist
		}
		cur = child
		parentID = child.ID
	}
	return cur, nil
}

func driveFileInfo(meta DriveMeta) FileInfo {
	fi := FileInfo{Name: meta.Name, Size: meta.Size, Mode: fs.ModeDir | 0o755, ModTime: meta.ModTime, IsDir: meta.dir()}
	if !fi.IsDir {
		fi.Mode = 0o644
		fi.MediaType = mediaTypeOf(meta.MimeType, meta.Name, nil)
		fi.Version = cmp.Or(meta.MD5, meta.Version)
	}
	return fi
}

// Stat implements Provider.
func (p *driveProvider) Stat(ctx context.Context, name string) (FileInfo, error) {
	meta, err := p.resolve(ctx, name)
	if err != nil {
		return FileInfo{}, err
	}
	return driveFileInfo(meta), nil
}

// Open implements Provider. A native Google Doc or Sheet opens as the
// bytes its codec reads: the Docs or Sheets API's JSON on a writable
// mount, else the HTML export. Other native files have no codec.
func (p *driveProvider) Open(ctx context.Context, name string) (File, error) {
	meta, err := p.resolve(ctx, name)
	if err != nil {
		return nil, err
	}
	if meta.dir() {
		return nil, fmt.Errorf("%w: %s", ErrIsDir, name)
	}
	info := driveFileInfo(meta)
	if !isGoogleNativeFile(meta.MimeType) {
		return newRemoteFile(ctx, info, func(ctx context.Context, off, n int64) (io.ReadCloser, error) {
			return p.api.GetMedia(ctx, meta.ID, off, n)
		}), nil
	}
	data, err := p.native(ctx, meta)
	if err != nil {
		return nil, err
	}
	info.Size = int64(len(data))
	return memFile{Reader: bytes.NewReader(data), info: info}, nil
}

// ReadDir implements Provider.
func (p *driveProvider) ReadDir(ctx context.Context, name string) ([]DirEntry, error) {
	meta, err := p.resolve(ctx, name)
	if err != nil {
		return nil, err
	}
	if !meta.dir() {
		return nil, ErrNotDir
	}
	kids, err := p.api.List(ctx, meta.ID)
	if err != nil {
		return nil, err
	}
	out := make([]DirEntry, 0, len(kids))
	for _, k := range kids {
		dir := k.dir() || k.TargetMime == mimeGoogleFolder
		typ := fs.FileMode(0)
		if dir {
			typ = fs.ModeDir
		}
		out = append(out, DirEntry{Name: k.Name, IsDir: dir, Type: typ})
	}
	return out, nil
}

// Remove implements Provider. Drive trash; does not follow shortcuts.
func (p *driveProvider) Remove(ctx context.Context, name string) error {
	meta, err := p.walk(ctx, name, false)
	if err != nil {
		return err
	}
	return p.api.Trash(ctx, meta.ID)
}

// MkdirAll implements Provider.
func (p *driveProvider) MkdirAll(ctx context.Context, name string) error {
	_, err := p.mkdirs(ctx, name)
	return err
}

const (
	driveMetaFields = "id,name,mimeType,modifiedTime,size,shortcutDetails,version,md5Checksum"
	driveListFields = "nextPageToken,files(" + driveMetaFields + ")"
)

// googleDrive implements DriveAPI with the Drive v3 REST API.
type googleDrive struct {
	c rest.Client
}

// NewGoogleDrive returns a DriveAPI that authenticates with holder
// (required). base is the API root ("" for Google's); httpClient nil is
// http.DefaultClient. Call it from OpenVFS when a drive bind arrives, then
// pass the result to Drive.
func NewGoogleDrive(holder *TokenHolder, base string, httpClient *http.Client) DriveAPI {
	return googleDrive{c: apiClient(holder, base, "https://www.googleapis.com/", httpClient, driveReplyErr)}
}

// driveQuery is q plus supportsAllDrives, which every Drive call sends.
func driveQuery(q url.Values) url.Values {
	q.Set("supportsAllDrives", "true")
	return q
}

// GetMeta implements DriveAPI.
func (g googleDrive) GetMeta(ctx context.Context, fileID string) (DriveMeta, error) {
	var f drive.File
	err := g.c.Call(ctx, http.MethodGet, "drive/v3/files/"+url.PathEscape(fileID), driveQuery(url.Values{"fields": {driveMetaFields}}), nil, &f)
	return fileToMeta(&f), err
}

// GetMedia implements DriveAPI.
func (g googleDrive) GetMedia(ctx context.Context, fileID string, off, n int64) (io.ReadCloser, error) {
	h := http.Header{}
	if r := httprange.Header(off, n); r != "" {
		h.Set("Range", r)
	}
	res, err := g.c.Media(ctx, "drive/v3/files/"+url.PathEscape(fileID), driveQuery(url.Values{"alt": {"media"}}), h) //nolint:bodyclose // httprange.Body returns the body or closes it
	if err != nil {
		return nil, err
	}
	return httprange.Body(res, off, n)
}

// Export implements DriveAPI (official HTML export is application/zip).
func (g googleDrive) Export(ctx context.Context, fileID, mimeType string) (io.ReadCloser, int64, error) {
	res, err := g.c.Media(ctx, "drive/v3/files/"+url.PathEscape(fileID)+"/export", url.Values{"mimeType": {mimeType}}, nil) //nolint:bodyclose // the caller closes the body
	if err != nil {
		return nil, 0, err
	}
	return res.Body, res.ContentLength, nil
}

// PutMedia implements DriveAPI.
func (g googleDrive) PutMedia(ctx context.Context, fileID, mediaMIME string, r io.Reader, _ int64) (DriveMeta, error) {
	var f drive.File
	err := google.Upload(ctx, g.c, http.MethodPatch, "upload/drive/v3/files/"+url.PathEscape(fileID), driveQuery(url.Values{"fields": {driveMetaFields}}), drive.File{}, mediaMIME, r, &f)
	return fileToMeta(&f), err
}

// Create implements DriveAPI. r == nil or mediaMIME == "" is metadata-only.
func (g googleDrive) Create(ctx context.Context, parentID, name, metadataMIME, mediaMIME string, r io.Reader, _ int64) (DriveMeta, error) {
	meta := drive.File{Name: name, MimeType: metadataMIME, Parents: []string{parentID}}
	q := driveQuery(url.Values{"fields": {driveMetaFields}})
	var f drive.File
	var err error
	if r != nil && mediaMIME != "" {
		err = google.Upload(ctx, g.c, http.MethodPost, "upload/drive/v3/files", q, meta, mediaMIME, r, &f)
	} else {
		err = g.c.Call(ctx, http.MethodPost, "drive/v3/files", q, meta, &f)
	}
	return fileToMeta(&f), err
}

// Trash implements DriveAPI (files.update trashed:true, not files.delete).
func (g googleDrive) Trash(ctx context.Context, fileID string) error {
	return g.c.Call(ctx, http.MethodPatch, "drive/v3/files/"+url.PathEscape(fileID), driveQuery(url.Values{}), drive.File{Trashed: true}, nil)
}

// Mkdir implements DriveAPI.
func (g googleDrive) Mkdir(ctx context.Context, parentID, name string) (DriveMeta, error) {
	return g.Create(ctx, parentID, name, mimeGoogleFolder, "", nil, 0)
}

// List implements DriveAPI.
func (g googleDrive) List(ctx context.Context, folderID string) ([]DriveMeta, error) {
	q := fmt.Sprintf("'%s' in parents and trashed = false", escapeDriveQ(folderID))
	return g.listQuery(ctx, q, 1000)
}

// Find lists children of folderID whose Drive name matches. Path resolve uses
// this instead of List so a large folder does not transfer every sibling.
func (g googleDrive) Find(ctx context.Context, folderID, name string) ([]DriveMeta, error) {
	q := fmt.Sprintf("'%s' in parents and name = '%s' and trashed = false",
		escapeDriveQ(folderID), escapeDriveQ(name))
	return g.listQuery(ctx, q, 100)
}

func (g googleDrive) listQuery(ctx context.Context, q string, pageSize int) ([]DriveMeta, error) {
	query := driveQuery(url.Values{
		"q":                         {q},
		"fields":                    {driveListFields},
		"includeItemsFromAllDrives": {"true"},
		"pageSize":                  {strconv.Itoa(pageSize)},
	})
	var out []DriveMeta
	for {
		var page drive.FileList
		if err := g.c.Call(ctx, http.MethodGet, "drive/v3/files", query, nil, &page); err != nil {
			return nil, err
		}
		for _, f := range page.Files {
			out = append(out, fileToMeta(f))
		}
		if page.NextPageToken == "" {
			return out, nil
		}
		query.Set("pageToken", page.NextPageToken)
	}
}

func fileToMeta(f *drive.File) DriveMeta {
	m := DriveMeta{
		ID:       f.ID,
		Name:     f.Name,
		MimeType: f.MimeType,
		Size:     f.Size,
		ModTime:  f.ModifiedTime,
		MD5:      f.MD5Checksum,
		IsDir:    f.MimeType == mimeGoogleFolder,
	}
	if f.Version != 0 {
		m.Version = strconv.FormatInt(f.Version, 10)
	}
	if f.ShortcutDetails != nil {
		m.TargetID = f.ShortcutDetails.TargetID
		m.TargetMime = f.ShortcutDetails.TargetMimeType
	}
	return m
}

func escapeDriveQ(id string) string {
	id = strings.ReplaceAll(id, `\`, `\\`)
	return strings.ReplaceAll(id, `'`, `\'`)
}

// driveReplyErr is replyErr, and ErrTooLarge for an export over Drive's
// export size limit (a 400 or 403).
func driveReplyErr(e *rest.Error) error {
	msg := strings.ToLower(e.Message)
	if (e.Code == http.StatusBadRequest || e.Code == http.StatusForbidden) &&
		(strings.Contains(msg, "exportsizelimitexceeded") || strings.Contains(msg, "export size")) {
		return ErrTooLarge
	}
	return replyErr(e)
}
