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

// NewMountIndexer returns x with its zero settings at their defaults. VFS,
// Brain and Scope.Namespace (brain Put requires namespace attrs) are
// required, and the chunk sizes must be in order.
func NewMountIndexer(x MountIndexer) (*MountIndexer, error) {
	if x.VFS == nil {
		return nil, fmt.Errorf("vfsindex: MountSession required")
	}
	if x.Brain == nil {
		return nil, fmt.Errorf("vfsindex: brain Engine required")
	}
	if err := x.Scope.Namespace.Validate(); err != nil {
		return nil, fmt.Errorf("vfsindex: scope namespace: %w", err)
	}
	sizes, err := x.Chunking.withDefaults()
	if err != nil {
		return nil, err
	}
	x.Chunking = sizes
	x.DocumentKind = cmp.Or(x.DocumentKind, DefaultDocumentKind)
	x.ChunkKind = cmp.Or(x.ChunkKind, DefaultChunkKind)
	x.MaxIndexBytes = cmp.Or(x.MaxIndexBytes, DefaultMaxIndexBytes)
	return &x, nil
}

// DocumentID returns the stable brain id for a virtual path (cleaned)
// under this scope.
func (x *MountIndexer) DocumentID(virtualPath string) uuid.UUID {
	return uuid.NewSHA1(documentIDNS, []byte(x.Scope.Namespace.Key()+"\x00"+path.Clean(virtualPath)))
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
	if spec, err := x.VFS.SpecAt(virtualPath); err == nil && spec.NotIndexed {
		return PathSkipped, nil
	}
	if st.IsDir {
		return PathDirectory, nil
	}
	return x.indexFile(ctx, path.Clean(virtualPath), st)
}

// UnindexPath soft-deletes the brain Document/Chunks for virtualPath without
// touching the VFS file. Returns true when a mirror was present and removed,
// false when nothing was indexed (idempotent noop).
func (x *MountIndexer) UnindexPath(ctx context.Context, virtualPath string) (bool, error) {
	err := x.Brain.SoftDelete(ctx, x.Scope, x.DocumentID(virtualPath))
	if errors.Is(err, brain.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// IndexPath indexes one virtual file (Stat, then IndexFile), or removes
// its mirror when the file is missing.
func (x *MountIndexer) IndexPath(ctx context.Context, virtualPath string) (PathIndexResult, error) {
	st, err := x.VFS.Route(ctx, virtualPath).Stat(ctx)
	switch {
	case errors.Is(err, vfs.ErrNotExist):
		if _, err := x.UnindexPath(ctx, virtualPath); err != nil {
			return "", err
		}
		return PathRemoved, nil
	case err != nil:
		return "", err
	}
	return x.IndexFile(ctx, virtualPath, st)
}

func (x *MountIndexer) indexFile(ctx context.Context, vpath string, st vfs.FileInfo) (PathIndexResult, error) {
	mt := st.MediaType
	if !vfs.IsTextLike(mt) && !x.VFS.Codecs().Projected(mt) {
		return PathSkipped, nil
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
		out, err := x.writeFile(ctx, vpath, doc)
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
		Kind:        x.DocumentKind,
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
func (x *MountIndexer) writeFile(ctx context.Context, vpath string, doc brain.Object) (PathIndexResult, error) {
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
		parts = blockParts(ctx, doc.Title, x.ChunkKind, structured, x.Chunking)
	} else {
		f, err := x.VFS.Route(ctx, vpath).Open(ctx)
		if err != nil {
			return "", err
		}
		defer f.Close()
		br := bufio.NewReaderSize(f, 64<<10)
		sample, _ = br.Peek(512)
		parts = streamParts(chunks(ctx, br, x.Chunking, x.MaxIndexBytes), x.ChunkKind)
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

// blockParts yields one Chunk per block of doc, the text of its span; a
// block over sizes.Max is split into content-defined chunks. A document
// without blocks is chunked like a plain-text file.
func blockParts(ctx context.Context, base, kind string, doc vfs.Textual, sizes ChunkSizes) iter.Seq2[brain.Object, error] {
	body := doc.Text()
	var blocks []vfs.Block
	if s, ok := doc.(vfs.Structured); ok {
		blocks = s.Blocks()
	}
	if len(blocks) == 0 {
		return streamParts(chunks(ctx, strings.NewReader(body), sizes, 0), kind)
	}
	return func(yield func(brain.Object, error) bool) {
		for _, b := range blocks {
			span := b.Style.Span
			seg, offset := body[span.Start:span.End], int64(span.Start)
			title := base + "#" + b.ID
			if len(seg) <= sizes.Max {
				ch := chunk{Text: seg, StartLine: span.StartLine, EndLine: span.EndLine, ByteStart: offset, ByteEnd: offset + int64(len(seg))}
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
				ch.StartLine, ch.EndLine = ch.StartLine+span.StartLine-1, ch.EndLine+span.StartLine-1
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
