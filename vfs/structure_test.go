package vfs_test

import (
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/vfs"
)

// TestTextDocument_markdownBlocks: a Markdown document's ATX outline is
// its blocks: a preamble, nested headings, a heading in a fence left out,
// and a repeated heading with a suffix.
func TestTextDocument_markdownBlocks(t *testing.T) {
	t.Parallel()
	const md = `Preamble here.

# Title

Intro.

## Install

Use go get.

## API

### Errors

Boom.

` + "```\n# not a heading\n```\n" + `
## Install

Dup title.
`
	doc := vfs.NewTextDocument("/work/README.md", "text/markdown", "utf-8", md)
	blocks := doc.Blocks()

	wantIDs := []string{"preamble", "title", "title/install", "title/api", "title/api/errors", "title/install-2"}
	gotIDs := blockIDs(blocks)
	if len(gotIDs) != len(wantIDs) {
		t.Fatalf("outline ids=%v want %v", gotIDs, wantIDs)
	}
	for i, id := range wantIDs {
		if gotIDs[i] != id {
			t.Fatalf("outline ids=%v want %v", gotIDs, wantIDs)
		}
	}
	if blocks[0].Kind != vfs.BlockKindPreamble || blocks[0].ID != "preamble" {
		t.Fatalf("preamble: %+v", blocks[0])
	}
	if blocks[1].ID != "title" || blocks[1].Style.Level != 1 || blocks[1].Text != "Title" {
		t.Fatalf("title: %+v", blocks[1])
	}
	if errBlock := blocks[4]; errBlock.Text != "Errors" || errBlock.Style.Attributes["heading_path"] != "title/api/errors" {
		t.Fatalf("title/api/errors: %+v", errBlock)
	}
	if inst, dup := blocks[2], blocks[5]; inst.Text != "Install" || dup.Text != "Install" {
		t.Fatalf("install headings: %+v %+v", inst, dup)
	}
}

func blockIDs(blocks []vfs.Block) []string {
	ids := make([]string, len(blocks))
	for i, b := range blocks {
		ids[i] = b.ID
	}
	return ids
}

// TestTextDocument_markdownStructureEdges: code and empty Markdown have no
// blocks. A heading may have three leading spaces, seven hashes or none
// after the hashes is not one, a heading in a ~~~ fence is not one, an
// empty title is "section", a repeated root heading gets a suffix, and
// closing hashes after a space are not in the title.
func TestTextDocument_markdownStructureEdges(t *testing.T) {
	t.Parallel()
	goDoc := vfs.NewTextDocument("/work/a.go", "text/x-go", "utf-8", "package a\n")
	if len(goDoc.Blocks()) != 0 {
		t.Fatalf("go blocks: %v", blockIDs(goDoc.Blocks()))
	}
	empty := vfs.NewTextDocument("/work/e.md", "text/markdown", "utf-8", "")
	if len(empty.Blocks()) != 0 {
		t.Fatalf("empty md blocks: %v", blockIDs(empty.Blocks()))
	}

	md := "   # Root\n\n" +
		"####### not heading\n" +
		"#nospace\n\n" +
		"~~~\n# fenced\n~~~\n\n" +
		"#   \n\n" +
		"## Child\n\n" +
		"# Root\n\n" +
		"# Closed ##\n\n" +
		"# Tight##\n\n" +
		"body under second root\n"
	doc := vfs.NewTextDocument("/work/edges.md", "text/markdown", "utf-8", md)
	blocks := doc.Blocks()
	ids := blockIDs(blocks)
	want := []string{"root", "section", "section/child", "root-2", "closed", "tight"}
	if len(ids) != len(want) {
		t.Fatalf("ids=%v want %v\ntext:\n%s", ids, want, md)
	}
	for i := range want {
		if ids[i] != want[i] {
			t.Fatalf("ids=%v want %v", ids, want)
		}
	}
	for _, id := range ids {
		if strings.Contains(id, "fenced") {
			t.Fatalf("fenced heading leaked: %v", ids)
		}
	}
	if root2 := blocks[3]; root2.Style.Level != 1 {
		t.Fatalf("root-2: %+v", root2)
	}
}
