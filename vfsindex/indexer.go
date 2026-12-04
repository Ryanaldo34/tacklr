package vfsindex

import (
	"bufio"
	"cmp"
	"context"
	"errors"
	"fmt"
	"iter"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/brain"
	"github.com/ryanaldo34/tacklr/vfs"
)

// Stable UUID namespace for path-derived document ids (not a secret).
var documentIDNS = uuid.MustParse("a1b2c3d4-e5f6-7890-abcd-ef1234567890")

// DefaultMaxIndexBytes caps how much of a plain-text file is indexed.
const DefaultMaxIndexBytes = 64 << 20 // 64 MiB per file

// maxConflictRetries bounds re-indexing a file another indexer committed first.
const maxConflictRetries = 3

// MountIndexer streams text-like mount files into brain Document + Chunk objects.
type MountIndexer struct {
	VFS   *vfs.MountSession
	Brain *brain.Engine
	Scope brain.Scope

	DocumentKind string // default Document
	ChunkKind    string // default Chunk
	// Chunking sizes the chunks; zero fields take DefaultChunkSizes.
	Chunking ChunkSizes
	// MaxIndexBytes caps how much of a plain-text file is read and indexed
	// (default DefaultMaxIndexBytes). Structured files (Markdown, Docs,
	// Sheets) are read whole, up to vfs.MaxReadFileBytes.
	MaxIndexBytes int64

	// Readers returns the source ACL for a file: the principals allowed to
	// read it (for example from Drive or SharePoint sharing). Its result is
	// stored on the Document and every Chunk, so search only shows the file
	// to scopes holding one of those principals. Nil, or an empty result,
	// leaves the file visible to every scope that covers Scope.Namespace.
	Readers ReadersFunc
}

// ReadersFunc resolves the principals that may read virtualPath at its source.
type ReadersFunc func(ctx context.Context, virtualPath string, st vfs.FileInfo) ([]string, error)

// NewMountIndexer validates required fields. Scope.Namespace must be set
// (brain Put requires namespace attrs).
func NewMountIndexer(ms *vfs.MountSession, eng *brain.Engine, scope brain.Scope) (*MountIndexer, error) {
	if ms == nil {
		return nil, fmt.Errorf("vfsindex: MountSession required")
	}
	if eng == nil {
		return nil, fmt.Errorf("vfsindex: brain Engine required")
	}
	if err := scope.Namespace.Validate(); err != nil {
		return nil, fmt.Errorf("vfsindex: scope namespace: %w", err)
	}
	return &MountIndexer{VFS: ms, Brain: eng, Scope: scope}, nil
}

// DocumentID returns the stable brain id for a virtual path under this scope.
func (x *MountIndexer) DocumentID(virtualPath string) uuid.UUID {
	return uuid.NewSHA1(documentIDNS, []byte(x.Scope.Namespace.Key()+"\x00"+virtualPath))
}

// PathIndexResult is a compact outcome of indexing one path
// (indexed|skipped|removed|directory). Used by agent tools and hosts.
type PathIndexResult string

const (
	// PathIndexed means Document/Chunks were written or re-chunked.
	PathIndexed PathIndexResult = "indexed"
	// PathSkipped means version match, binary, non-text, or a NotIndexed mount.
	PathSkipped PathIndexResult = "skipped"
	// PathRemoved means the path was missing and any brain mirror was soft-deleted.
	PathRemoved PathIndexResult = "removed"
	// PathDirectory means the path is a directory (IndexPath does nothing for a directory).
	PathDirectory PathIndexResult = "directory"
)

// IndexFile indexes a path already known to exist (caller Stat'd).
// It does not Stat again, so batch tools can validate once then index.
func (x *MountIndexer) IndexFile(ctx context.Context, virtualPath string, st vfs.FileInfo) (PathIndexResult, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	cleaned, err := vfs.CleanPath(virtualPath)
	if err != nil {
		return "", err
	}
	if spec, err := x.VFS.SpecAt(cleaned); err == nil && spec.NotIndexed {
		return PathSkipped, nil
	}
	if st.IsDir {
		return PathDirectory, nil
	}
	return x.indexFile(ctx, cleaned, st)
}

// UnindexPath soft-deletes the brain Document/Chunks for virtualPath without
// touching the VFS file. Returns true when a mirror was present and removed,
// false when nothing was indexed (idempotent noop).
func (x *MountIndexer) UnindexPath(ctx context.Context, virtualPath string) (bool, error) {
	cleaned, err := vfs.CleanPath(virtualPath)
	if err != nil {
		return false, err
	}
	err = x.Brain.SoftDelete(ctx, x.Scope, x.DocumentID(cleaned))
	if errors.Is(err, brain.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// IndexPath indexes one virtual file (Stat, then IndexFile), or removes
// its mirror when the file is missing.
func (x *MountIndexer) IndexPath(ctx context.Context, virtualPath string) (PathIndexResult, error) {
	cleaned, err := vfs.CleanPath(virtualPath)
	if err != nil {
		return "", err
	}
	st, err := x.VFS.Route(ctx, cleaned).Stat(ctx)
	switch {
	case errors.Is(err, vfs.ErrNotExist):
		if _, err := x.UnindexPath(ctx, cleaned); err != nil {
			return "", err
		}
		return PathRemoved, nil
	case err != nil:
		return "", err
	}
	return x.IndexFile(ctx, cleaned, st)
}

func (x *MountIndexer) indexFile(ctx context.Context, vpath string, st vfs.FileInfo) (PathIndexResult, error) {
	mt := cmp.Or(st.MediaType, "application/octet-stream")
	if !vfs.IsTextLike(mt) && !x.VFS.Codecs().Projected(mt) {
		return PathSkipped, nil
	}
	sizes, err := x.Chunking.withDefaults()
	if err != nil {
		return "", err
	}
	readers, err := x.readers(ctx, vpath, st)
	if err != nil {
		return "", err
	}
	doc := x.document(vpath, st, mt, readers)
	unchanged, err := x.unchanged(ctx, doc.ID, st.Version, readers)
	if err != nil {
		return "", err
	}
	if unchanged {
		return PathSkipped, nil
	}
	for attempt := 1; ; attempt++ {
		out, err := x.writeFile(ctx, vpath, doc, sizes)
		if !errors.Is(err, brain.ErrConflict) || attempt == maxConflictRetries {
			return out, err
		}
	}
}

// readers resolves the file's source ACL, sorted so a re-index can compare it.
func (x *MountIndexer) readers(ctx context.Context, vpath string, st vfs.FileInfo) ([]string, error) {
	if x.Readers == nil {
		return nil, nil
	}
	got, err := x.Readers(ctx, vpath, st)
	if err != nil {
		return nil, fmt.Errorf("vfsindex: readers for %s: %w", vpath, err)
	}
	if len(got) == 0 {
		return nil, nil
	}
	return slices.Compact(slices.Sorted(slices.Values(got))), nil
}

// document is the Document object that mirrors the file at vpath.
func (x *MountIndexer) document(vpath string, st vfs.FileInfo, mt string, readers []string) brain.Object {
	doc := brain.Object{
		ID:          x.DocumentID(vpath),
		Kind:        cmp.Or(x.DocumentKind, DefaultDocumentKind),
		Title:       path.Base(vpath),
		Summary:     vpath,
		ContentType: mt,
		Readers:     readers,
		Properties: map[string]any{
			PropVFSPath:   vpath,
			PropSize:      float64(st.Size),
			PropMediaType: mt,
		},
	}
	if st.Version != "" {
		doc.Properties[PropSourceVersion] = st.Version
	}
	if !st.ModTime.IsZero() {
		doc.Properties[PropMTime] = st.ModTime.UTC().Format(time.RFC3339)
	}
	return doc
}

// unchanged reports whether the Document already mirrors this version of
// the file with these readers, so the file is not opened at all. A backend
// without versions always reads; unchanged chunks then write nothing.
func (x *MountIndexer) unchanged(ctx context.Context, id uuid.UUID, version string, readers []string) (bool, error) {
	if version == "" {
		return false, nil
	}
	existing, err := x.Brain.Get(ctx, x.Scope, id)
	if errors.Is(err, brain.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	v, _ := existing.Properties[PropSourceVersion].(string)
	return v == version && slices.Equal(existing.Readers, readers), nil
}

// writeFile reads the file once and replaces doc's Chunks with one PutTree.
// Chunks stream into PutTree, which embeds and writes only the ones whose
// text changed; a failure leaves the previous version in place.
func (x *MountIndexer) writeFile(ctx context.Context, vpath string, doc brain.Object, sizes ChunkSizes) (PathIndexResult, error) {
	kind := cmp.Or(x.ChunkKind, DefaultChunkKind)
	structured, err := x.readStructured(ctx, vpath, doc.ContentType)
	if err != nil {
		return "", err
	}
	var parts iter.Seq2[brain.Object, error]
	var sample []byte
	if structured != nil {
		text := structured.Text()
		sample = []byte(text[:min(len(text), 512)])
		doc.ContentType = cmp.Or(structured.MediaType(), doc.ContentType)
		doc.Properties[PropMediaType] = doc.ContentType
		parts = blockParts(ctx, doc.Title, kind, structured, sizes, x.VFS.Codecs().Projected(structured.MediaType()))
	} else {
		f, err := x.VFS.Route(ctx, vpath).Open(ctx)
		if err != nil {
			return "", err
		}
		defer f.Close()
		br := bufio.NewReaderSize(f, 64<<10)
		sample, _ = br.Peek(512)
		parts = streamParts(chunks(ctx, br, sizes, cmp.Or(x.MaxIndexBytes, DefaultMaxIndexBytes)), kind)
	}
	if isBinarySample(sample) {
		return PathSkipped, nil
	}
	if _, err := x.Brain.PutTree(ctx, x.Scope, doc, parts); err != nil {
		return "", err
	}
	return PathIndexed, nil
}

// readStructured decodes a file whose media type has a block tree. It
// returns nil, so the file streams as plain text, for other types and for
// files its codec cannot read: over vfs.MaxReadFileBytes, not UTF-8, or not
// supported.
func (x *MountIndexer) readStructured(ctx context.Context, vpath, mt string) (vfs.Textual, error) {
	if !x.VFS.Codecs().HasStructure(mt) {
		return nil, nil
	}
	doc, err := x.VFS.Route(ctx, vpath).ReadText(ctx)
	if errors.Is(err, vfs.ErrTooLarge) || errors.Is(err, vfs.ErrInvalidUTF8) || errors.Is(err, vfs.ErrNotSupported) {
		return nil, nil
	}
	return doc, err
}

// streamParts maps streamed chunks to Chunk parts. Blank chunks are dropped.
func streamParts(src iter.Seq2[chunk, error], kind string) iter.Seq2[brain.Object, error] {
	return func(yield func(brain.Object, error) bool) {
		for ch, err := range src {
			if err != nil {
				yield(brain.Object{}, err)
				return
			}
			if strings.TrimSpace(ch.Text) == "" {
				continue
			}
			if !yield(chunkPart(kind, "", "", ch), nil) {
				return
			}
		}
	}
}

// blockParts yields one Chunk per block of doc; a block over sizes.Max is
// split into content-defined chunks. A document without blocks is chunked
// like a plain-text file. projected says doc's codec is rich or grid: its
// block spans are not line numbers.
func blockParts(ctx context.Context, base, kind string, doc vfs.Textual, sizes ChunkSizes, projected bool) iter.Seq2[brain.Object, error] {
	body := doc.Text()
	var blocks []vfs.Block
	if s, ok := doc.(vfs.Structured); ok {
		blocks = s.Blocks()
	}
	if len(blocks) == 0 {
		return streamParts(chunks(ctx, strings.NewReader(body), sizes, 0), kind)
	}
	var starts []int
	if !projected {
		starts = lineStarts(body)
	}
	return func(yield func(brain.Object, error) bool) {
		for _, b := range blocks {
			start, end := b.Style.Span.StartLine, b.Style.Span.EndLine
			seg, offset := b.Text, int64(0)
			if !projected {
				seg, offset = lineSpan(body, starts, start, end), int64(starts[start-1])
			}
			title := base + "#" + b.ID
			if len(seg) <= sizes.Max {
				ch := chunk{Text: seg, StartLine: start, EndLine: end, ByteStart: offset, ByteEnd: offset + int64(len(seg))}
				if !yield(chunkPart(kind, title, b.ID, ch), nil) {
					return
				}
				continue
			}
			for ch, err := range chunks(ctx, strings.NewReader(seg), sizes, 0) {
				if err != nil {
					yield(brain.Object{}, err)
					return
				}
				ch.StartLine, ch.EndLine = ch.StartLine+start-1, ch.EndLine+start-1
				ch.ByteStart, ch.ByteEnd = ch.ByteStart+offset, ch.ByteEnd+offset
				if !yield(chunkPart(kind, title, b.ID, ch), nil) {
					return
				}
			}
		}
	}
}

// chunkPart is the Chunk object for ch. Line and byte ranges live in
// properties, not the title, so moving a chunk never changes its embedding.
func chunkPart(kind, title, blockID string, ch chunk) brain.Object {
	props := map[string]any{
		PropStartLine: float64(ch.StartLine),
		PropEndLine:   float64(ch.EndLine),
		PropByteStart: float64(ch.ByteStart),
		PropByteEnd:   float64(ch.ByteEnd),
	}
	if blockID != "" {
		props[PropBlockID] = blockID
		props[PropHeadingPath] = blockID
	}
	return brain.Object{Kind: kind, Title: title, Content: ch.Text, Properties: props}
}

// lineStarts returns byte offsets of each line start (matches strings.Split count).
func lineStarts(text string) []int {
	starts := make([]int, 1, strings.Count(text, "\n")+1)
	starts[0] = 0
	for i := range len(text) {
		if text[i] == '\n' {
			starts = append(starts, i+1)
		}
	}
	return starts
}

// lineSpan returns body lines [start, end) as a substring of body (1-based
// half-open). A Markdown section spans at least its heading line, and ends
// at the line after the body at most.
func lineSpan(body string, starts []int, start, end int) string {
	if end > len(starts) {
		return body[starts[start-1]:]
	}
	// Drop the '\n' that ends the last included line.
	return body[starts[start-1] : starts[end-1]-1]
}
