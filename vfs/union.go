package vfs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// unionProvider is a read-only merge of member providers at one alias.
// First-level names must be unique across members.
type unionProvider struct {
	members []Provider
}

// Union merges backends into one read-only Open. Skill packs use
// Tree(At("skills", Union(...))) when skills live on the workspace. A
// first-level name that two members have fails the open.
func Union(opens ...Open) Open {
	return func(ctx context.Context, sessionID string, b mount.Binding) (Provider, error) {
		if len(opens) == 0 {
			return nil, fmt.Errorf("vfs: Union requires members")
		}
		members := make([]Provider, 0, len(opens))
		for _, open := range opens {
			if open == nil {
				return nil, fmt.Errorf("vfs: Union member open is required")
			}
			p, err := open(ctx, sessionID, b)
			if err != nil {
				return nil, err
			}
			if p == nil {
				continue
			}
			members = append(members, p)
		}
		u := unionProvider{members: members}
		if _, err := u.mergeRoot(ctx); err != nil {
			return nil, err
		}
		return u, nil
	}
}

func (p unionProvider) Stat(ctx context.Context, name string) (FileInfo, error) {
	if name == "" {
		return FileInfo{Name: ".", Mode: fs.ModeDir | 0o755, IsDir: true}, nil
	}
	m, err := p.owner(ctx, name)
	if err != nil {
		return FileInfo{}, err
	}
	return m.Stat(ctx, name)
}

func (p unionProvider) Open(ctx context.Context, name string) (File, error) {
	m, err := p.owner(ctx, name)
	if err != nil {
		return nil, err
	}
	return m.Open(ctx, name)
}

func (p unionProvider) ReadDir(ctx context.Context, name string) ([]DirEntry, error) {
	if name == "" {
		return p.mergeRoot(ctx)
	}
	m, err := p.owner(ctx, name)
	if err != nil {
		return nil, err
	}
	return m.ReadDir(ctx, name)
}

func (unionProvider) Put(context.Context, string, []byte) error { return ErrReadOnly }
func (unionProvider) Remove(context.Context, string) error      { return ErrReadOnly }
func (unionProvider) MkdirAll(context.Context, string) error    { return ErrReadOnly }

func (p unionProvider) mergeRoot(ctx context.Context) ([]DirEntry, error) {
	seen := make(map[string]DirEntry)
	for _, m := range p.members {
		ents, err := m.ReadDir(ctx, "")
		if err != nil {
			return nil, err
		}
		for _, e := range ents {
			if _, ok := seen[e.Name]; ok {
				return nil, ErrAmbiguous
			}
			seen[e.Name] = e
		}
	}
	out := make([]DirEntry, 0, len(seen))
	for _, e := range seen {
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b DirEntry) int { return cmp.Compare(a.Name, b.Name) })
	return out, nil
}

func (p unionProvider) owner(ctx context.Context, rel string) (Provider, error) {
	first, _, _ := strings.Cut(rel, "/")
	var hit Provider
	for _, m := range p.members {
		_, err := m.Stat(ctx, first)
		if err == nil {
			if hit != nil {
				return nil, ErrAmbiguous
			}
			hit = m
			continue
		}
		if !errors.Is(err, ErrNotExist) {
			return nil, err
		}
	}
	if hit == nil {
		return nil, ErrNotExist
	}
	return hit, nil
}
