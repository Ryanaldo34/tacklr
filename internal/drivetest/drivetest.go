// Package drivetest is an internal httptest fixture for Drive, Docs, and Sheets.
package drivetest

import (
	"bytes"
	"crypto/md5" //nolint:gosec // G501: Drive reports md5Checksum; the fake matches it
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/vfs"
)

const folderMIME = "application/vnd.google-apps.folder"

// Node is one Drive file or folder in the fixture. API is the reply of
// documents.get or spreadsheets.get.
type Node struct {
	Meta   File
	Parent string
	Body   []byte
	API    []byte
}

// FX is an in-memory Drive tree that speaks Drive v3, Docs, and Sheets HTTP.
type FX struct {
	mu     sync.Mutex
	nodes  map[string]*Node
	faults []*Fault
	seq    int
	mux    *http.ServeMux
}

// Fault is one planned failure of a call to the fixture.
type Fault struct {
	// Call is the API method that fails: files.get, files.media,
	// files.list, files.create, files.update, documents.get
	// or spreadsheets.get.
	Call string
	// ID is the file, document or spreadsheet the call names (the folder
	// for files.list). An empty ID matches every call.
	ID string
	// Status is the HTTP status of the Google error reply.
	Status int
	// Message is the message of the Google error reply.
	Message string
	// Cut answers 200 and then drops the connection in the body. It is
	// for drops: a request that gets no reply at all is sent again by
	// net/http, so the call does not fail.
	Cut bool
}

// New returns an empty fixture.
func New() *FX {
	d := &FX{nodes: make(map[string]*Node)}
	d.mux = d.routes()
	return d
}

// Tree is the shared Drive fixture used by mount tests.
func Tree() *FX {
	d := New()
	d.Add("", File{ID: "root-a", Name: "Contracts", MimeType: folderMIME}, nil)
	d.Add("", File{ID: "root-b", Name: "Notes", MimeType: folderMIME}, nil)
	d.Add("root-a", File{ID: "nda", Name: "nda.pdf", MimeType: "application/pdf", Size: 4}, []byte("%PDF"))
	d.Add("root-a", File{ID: "sub", Name: "acme", MimeType: folderMIME}, nil)
	d.Add("sub", File{ID: "note", Name: "note.md", MimeType: "text/markdown", Size: 6}, []byte("# hi\n\n"))
	d.Add("root-a", File{ID: "dup1", Name: "dup.txt", MimeType: "text/plain", Size: 1}, []byte("a"))
	d.Add("root-a", File{ID: "dup2", Name: "dup.txt", MimeType: "text/plain", Size: 1}, []byte("b"))
	d.Add("root-a", File{ID: "doc1", Name: "Spec", MimeType: "application/vnd.google-apps.document"}, nil)
	d.Add("root-a", File{ID: "sheet1", Name: "Budget", MimeType: "application/vnd.google-apps.spreadsheet"}, nil)
	d.Add("root-a", File{ID: "slides1", Name: "Deck", MimeType: "application/vnd.google-apps.presentation"}, nil)
	d.Add("root-b", File{ID: "readme", Name: "readme.txt", MimeType: "text/plain", Size: 5}, []byte("hello"))
	d.Add("root-b", File{
		ID: "sc-folder", Name: "alias", MimeType: "application/vnd.google-apps.shortcut",
		ShortcutDetails: &ShortcutDetails{TargetID: "sub", TargetMimeType: folderMIME},
	}, nil)
	return d
}

// Add inserts a node.
func (d *FX) Add(parent string, meta File, body []byte) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if meta.ModifiedTime.IsZero() {
		meta.ModifiedTime = time.Now().UTC()
	}
	if meta.Version == 0 && meta.MimeType != folderMIME {
		meta.Version = 1
	}
	meta.MD5Checksum = checksum(meta.MimeType, body)
	d.nodes[meta.ID] = &Node{Meta: meta, Parent: parent, Body: slices.Clone(body)}
}

// Edit changes the node id with fn, as another Drive client would. It
// fails t when there is no such node.
func (d *FX) Edit(t testing.TB, id string, fn func(*Node)) {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	n, ok := d.nodes[id]
	if !ok {
		t.Fatalf("drivetest: no node %q", id)
	}
	fn(n)
}

// checksum is Drive's md5Checksum: set for files with bytes, never for
// folders or Google-native files.
func checksum(mimeType string, body []byte) string {
	if len(body) == 0 || strings.HasPrefix(mimeType, "application/vnd.google-apps.") {
		return ""
	}
	return fmt.Sprintf("%x", md5.Sum(body)) //nolint:gosec // G401: Drive's checksum is md5
}

// Fail plans f. The faults that match one call occur in the order they
// were planned.
func (d *FX) Fail(f Fault) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.faults = append(d.faults, &f)
}

// Open opens Drive against this fixture over httptest.
func Open(t testing.TB, fx *FX) vfs.Open {
	t.Helper()
	srv := httptest.NewServer(fx)
	t.Cleanup(srv.Close)
	return vfs.Drive(srv.URL+"/", srv.Client())
}

// Workspace is a session tree for a supervisor whose one member, drive,
// is the Drive of fx: a binding named drive mounts one of its folders.
func Workspace(t testing.TB, fx *FX) vfs.OpenVFS {
	t.Helper()
	return vfs.Tree(vfs.At("drive", Open(t, fx)))
}

// ServeHTTP answers the Drive v3, Docs v1 and Sheets v4 calls of the vfs
// clients.
func (d *FX) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.mux.ServeHTTP(w, r)
}

// routes maps each API method to its handler. Every handler runs with d.mu
// held, after the planned fault of its call.
func (d *FX) routes() *http.ServeMux {
	mux := http.NewServeMux()
	handle := func(pattern, call string, id func(*http.Request) string, h func(http.ResponseWriter, *http.Request, string)) {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			name, target := call, id(r)
			if r.URL.Query().Get("alt") == "media" {
				name = "files.media"
			}
			if d.fault(w, name, target) {
				return
			}
			h(w, r, target)
		})
	}
	file := func(r *http.Request) string { return r.PathValue("id") }
	parent := func(r *http.Request) string { return listQuery(r).parent }
	none := func(*http.Request) string { return "" }

	handle("GET /drive/v3/files", "files.list", parent, d.serveList)
	handle("POST /drive/v3/files", "files.create", none, d.serveCreate)
	handle("POST /upload/drive/v3/files", "files.create", none, d.serveCreate)
	handle("GET /drive/v3/files/{id}", "files.get", file, d.withNode(d.serveGet))
	handle("PATCH /drive/v3/files/{id}", "files.update", file, d.withNode(d.servePatch))
	handle("PATCH /upload/drive/v3/files/{id}", "files.update", file, d.withNode(d.servePatch))
	handle("GET /v1/documents/{id}", "documents.get", file, d.withNode(d.serveAPI))
	handle("GET /v4/spreadsheets/{id}", "spreadsheets.get", file, d.withNode(d.serveAPI))
	return mux
}

// fault answers the first planned fault of call on id and reports whether
// one occurred.
func (d *FX) fault(w http.ResponseWriter, call, id string) bool {
	i := slices.IndexFunc(d.faults, func(f *Fault) bool {
		return f.Call == call && (f.ID == "" || f.ID == id)
	})
	if i < 0 {
		return false
	}
	f := d.faults[i]
	d.faults = slices.Delete(d.faults, i, i+1)
	if !f.Cut {
		writeDriveErr(w, f.Status, f.Message)
		return true
	}
	w.Header().Set("Content-Length", "1024")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("{"))
	_ = http.NewResponseController(w).Flush()
	panic(http.ErrAbortHandler)
}

// withNode answers 404 for an ID that names no node, and else calls h
// with the node.
func (d *FX) withNode(h func(http.ResponseWriter, *http.Request, *Node)) func(http.ResponseWriter, *http.Request, string) {
	return func(w http.ResponseWriter, r *http.Request, id string) {
		n, ok := d.nodes[id]
		if !ok {
			writeDriveErr(w, http.StatusNotFound, "not found")
			return
		}
		h(w, r, n)
	}
}

// fileQuery is the folder and the name of a files.list q, which the vfs
// client writes as "'<folder>' in parents[ and name = '<name>'] and ...".
type fileQuery struct{ parent, name string }

func listQuery(r *http.Request) fileQuery {
	q := r.URL.Query().Get("q")
	parent, _, _ := strings.Cut(strings.TrimPrefix(q, "'"), "'")
	_, name, _ := strings.Cut(q, "name = '")
	name, _, _ = strings.Cut(name, "'")
	return fileQuery{parent: parent, name: name}
}

func (d *FX) serveList(w http.ResponseWriter, r *http.Request, parent string) {
	name := listQuery(r).name
	var nodes []*Node
	for _, n := range d.nodes {
		if n.Parent == parent && (name == "" || n.Meta.Name == name) {
			nodes = append(nodes, n)
		}
	}
	slices.SortFunc(nodes, func(a, b *Node) int { return strings.Compare(a.Meta.ID, b.Meta.ID) })
	from, _ := strconv.Atoi(r.URL.Query().Get("pageToken"))
	to := min(from+2, len(nodes))
	files := []File{}
	for _, n := range nodes[from:to] {
		files = append(files, n.Meta)
	}
	page := map[string]any{"files": files}
	if to < len(nodes) {
		page["nextPageToken"] = strconv.Itoa(to)
	}
	writeDriveJSON(w, http.StatusOK, page)
}

// serveGet answers files.get: the metadata, or the bytes for alt=media.
func (d *FX) serveGet(w http.ResponseWriter, r *http.Request, n *Node) {
	if r.URL.Query().Get("alt") != "media" {
		writeDriveJSON(w, http.StatusOK, n.Meta)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(n.Body))
}

func (d *FX) serveAPI(w http.ResponseWriter, _ *http.Request, n *Node) {
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(n.API)
}

// serveCreate answers files.create.
func (d *FX) serveCreate(w http.ResponseWriter, r *http.Request, _ string) {
	meta, media := readDriveUpload(r)
	name, _ := meta["name"].(string)
	mimeType, _ := meta["mimeType"].(string)
	parent := ""
	if parents, ok := meta["parents"].([]any); ok && len(parents) > 0 {
		parent, _ = parents[0].(string)
	}
	d.seq++
	id := fmt.Sprintf("id-%s-%d", name, d.seq)
	n := &Node{
		Parent: parent,
		Body:   media,
		Meta: File{
			ID: id, Name: name, MimeType: mimeType,
			Size: int64(len(media)), ModifiedTime: time.Now().UTC(), Version: 1,
			MD5Checksum: checksum(mimeType, media),
		},
	}
	d.nodes[id] = n
	writeDriveJSON(w, http.StatusOK, n.Meta)
}

// servePatch answers files.update: a trash, or new bytes.
func (d *FX) servePatch(w http.ResponseWriter, r *http.Request, n *Node) {
	meta, media := readDriveUpload(r)
	if trashed, _ := meta["trashed"].(bool); trashed {
		delete(d.nodes, n.Meta.ID)
		writeDriveJSON(w, http.StatusOK, n.Meta)
		return
	}
	n.Body = media
	n.Meta.Size = int64(len(media))
	n.Meta.ModifiedTime = time.Now().UTC()
	n.Meta.MD5Checksum = checksum(n.Meta.MimeType, media)
	writeDriveJSON(w, http.StatusOK, n.Meta)
}

func writeDriveJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func writeDriveErr(w http.ResponseWriter, status int, msg string) {
	writeDriveJSON(w, status, map[string]any{"error": map[string]any{"code": status, "message": msg}})
}

// readDriveUpload is the JSON metadata and the media of a multipart upload,
// or the JSON metadata of a plain request.
func readDriveUpload(r *http.Request) (meta map[string]any, media []byte) {
	meta = map[string]any{}
	mediaType, params, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if !strings.HasPrefix(mediaType, "multipart/") {
		_ = json.NewDecoder(r.Body).Decode(&meta)
		return meta, nil
	}
	mr := multipart.NewReader(r.Body, params["boundary"])
	for {
		part, err := mr.NextPart()
		if err != nil {
			return meta, media
		}
		body, _ := io.ReadAll(part)
		if strings.Contains(part.Header.Get("Content-Type"), "json") {
			_ = json.Unmarshal(body, &meta)
		} else {
			media = body
		}
	}
}

// File is a Drive v3 file or folder, as the fake keeps and serves it.
type File struct {
	ID              string           `json:"id,omitempty"`
	Name            string           `json:"name,omitempty"`
	MimeType        string           `json:"mimeType,omitempty"`
	Size            int64            `json:"size,omitempty,string"`
	Version         int64            `json:"version,omitempty,string"`
	MD5Checksum     string           `json:"md5Checksum,omitempty"`
	ModifiedTime    time.Time        `json:"modifiedTime,omitzero"`
	ShortcutDetails *ShortcutDetails `json:"shortcutDetails,omitempty"`
	Parents         []string         `json:"parents,omitempty"`
	Trashed         bool             `json:"trashed,omitempty"`
}

// ShortcutDetails is the target of a shortcut file.
type ShortcutDetails struct {
	TargetID       string `json:"targetId,omitempty"`
	TargetMimeType string `json:"targetMimeType,omitempty"`
}
