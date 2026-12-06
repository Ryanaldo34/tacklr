package vfs

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// Request is the session's user-owned folders and the source of their
// credentials, for Root, the root of the session's tree. A member is bound
// when a binding's Alias or Provider is its name; Tree gives a bound member
// a TokenHolder of Credentials for Root, named by the member's name. It
// holds no secret.
type Request struct {
	Bindings    []mount.Binding
	Credentials mount.Credentials
	Root        string
}

// OpenVFS builds a turn-scoped MountSession. Nil OpenVFS means no VFS.
type OpenVFS func(ctx context.Context, sessionID string, req Request) (*MountSession, error)

// WithCodecs opens the tree with codecs added to the text codec and the
// codecs of the mounted backends' own types, for example vfs/adapters' Word
// and Excel:
//
//	vfs.Tree(members...).WithCodecs(adapters.Codecs()...)
//
// Only the codecs a host names are linked into its binary.
func (o OpenVFS) WithCodecs(codecs ...Codec) OpenVFS {
	return func(ctx context.Context, sessionID string, req Request) (*MountSession, error) {
		ms, err := o(ctx, sessionID, req)
		if err != nil {
			return nil, err
		}
		if ms.codecs, err = ms.codecs.with(codecs...); err != nil {
			return nil, err
		}
		return ms, nil
	}
}

// Slot is one member as Tree opens it for a session: Name is the member's
// name under /workspace. Binding is the member's binding in the Request,
// and Token the user's credential of it; both are zero for an unbound
// member.
type Slot struct {
	Session string
	Name    string
	Binding mount.Binding
	Token   *TokenHolder
}

// Open opens a Provider for slot. Close over clients in the function. A
// nil Provider and nil error means skip (a user-owned backend with no
// binding).
type Open func(ctx context.Context, slot Slot) (Provider, error)

// Member is one /workspace/<name> backend.
type Member struct {
	name     string
	open     Open
	readOnly bool
}

// At names a backend under /workspace. name is the first path segment
// (/workspace/scratch/…).
func At(name string, open Open) Member {
	return Member{name: strings.TrimSpace(name), open: open}
}

// ReadOnly marks a member with no binding in the Request read-only. A bound
// member takes writes only when its Binding is Writable.
func (m Member) ReadOnly() Member {
	m.readOnly = true
	return m
}

// Tree mounts every member under /workspace — the only top-level mount.
func Tree(members ...Member) OpenVFS {
	return func(ctx context.Context, sessionID string, req Request) (*MountSession, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ms := &MountSession{mounts: map[string]mountEntry{}, codecs: builtinCodecs}
		for _, m := range members {
			if m.open == nil {
				return nil, fmt.Errorf("vfs: At open is required")
			}
			if err := validSegment(m.name); err != nil {
				return nil, err
			}
			if _, ok := ms.mounts[m.name]; ok {
				return nil, ErrAmbiguous
			}
			slot := Slot{Session: sessionID, Name: m.name}
			readOnly := m.readOnly
			if i := slices.IndexFunc(req.Bindings, func(b mount.Binding) bool {
				return b.Alias() == m.name || strings.TrimSpace(b.Provider) == m.name
			}); i >= 0 {
				slot.Binding = req.Bindings[i]
				slot.Token = &TokenHolder{Credentials: req.Credentials, Session: req.Root, Name: m.name, Now: time.Now}
				readOnly = !slot.Binding.Writable
			}
			p, err := m.open(ctx, slot)
			if err != nil {
				return nil, err
			}
			if p == nil {
				continue
			}
			if cs, ok := p.(codecSource); ok {
				ms.codecs = ms.codecs.adding(cs.codecs())
			}
			ms.mounts[m.name] = mountEntry{provider: p, readOnly: readOnly}
		}
		return ms, nil
	}
}
