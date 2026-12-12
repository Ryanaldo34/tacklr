// Package knowledge is the data of the knowledge an agent host's tools
// reach through the engine, which the engine's brain, the agent host link
// and the agent host SDK share: namespaces, kind and relation catalogs,
// result pages, opened records and ingested files.
package knowledge

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// ErrInvalid groups validation failures of a namespace.
var ErrInvalid = errors.New("brain: invalid")

// SessionTailName is the namespace attribute that names the session a
// saved window belongs to. Only a scope whose SessionID names it reads
// what is saved under it, and tool callers cannot set it.
const SessionTailName = "session"

// Attr is one named isolation dimension (org, workspace, …).
// Name and Value must be non-empty and must not contain '.'.
type Attr struct {
	Name  string `json:"name" desc:"Attribute name (e.g. org, workspace)."`
	Value string `json:"value" desc:"Attribute value. Must not contain '.'."`
}

// Namespace is ordered named isolation attrs. The first attr is the tenant:
// the boundary every store filters on by equality, so no scope ever reaches
// another tenant's rows. Every Scope needs a namespace; an empty one covers
// nothing.
type Namespace []Attr

// Empty reports whether n has no attributes.
func (n Namespace) Empty() bool { return len(n) == 0 }

// Key is a canonical, collision-free encoding of n (names and values), for
// deriving stable ids. Unlike String, {a=x.y} and {a=x, b=y} differ.
func (n Namespace) Key() string {
	var b strings.Builder
	for _, a := range n {
		b.WriteString(strconv.Quote(a.Name))
		b.WriteByte('=')
		b.WriteString(strconv.Quote(a.Value))
		b.WriteByte(';')
	}
	return b.String()
}

// String joins attribute values with "." for display.
func (n Namespace) String() string {
	parts := make([]string, len(n))
	for i, a := range n {
		parts[i] = a.Value
	}
	return strings.Join(parts, ".")
}

// Clone returns a copy of n.
func (n Namespace) Clone() Namespace { return slices.Clone(n) }

// Equal reports whether n and o have the same attrs in the same order.
func (n Namespace) Equal(o Namespace) bool { return slices.Equal(n, o) }

// Covers reports whether obj is visible under this scope: both have the same
// tenant (first attr), and every other scope attr is on obj with the same
// value. An empty scope covers nothing.
func (scope Namespace) Covers(obj Namespace) bool {
	if len(scope) == 0 || len(obj) == 0 || scope[0] != obj[0] {
		return false
	}
	for _, a := range scope[1:] {
		if !slices.Contains(obj, a) {
			return false
		}
	}
	return true
}

// Tenant is n's first attr as a namespace of its own (nil for an empty n).
func (n Namespace) Tenant() Namespace {
	return n[:min(len(n), 1)]
}

// Bind merges a per-call namespace onto this host ceiling: the widest
// namespace the host lets a caller reach. The ceiling is required. Call may
// add attrs to narrow it. A call value that disagrees with a ceiling attr,
// or a call attr named SessionTailName, is invalid.
func (ceiling Namespace) Bind(call Namespace) (Namespace, error) {
	if err := ceiling.Validate(); err != nil {
		return nil, fmt.Errorf("host ceiling: %w", err)
	}
	if _, ok := call.Session(); ok {
		return nil, fmt.Errorf("%w: namespace attr %q is reserved", ErrInvalid, SessionTailName)
	}
	have := make(map[string]string, len(ceiling))
	for _, a := range ceiling {
		have[a.Name] = a.Value
	}
	out := ceiling.Clone()
	for _, a := range call {
		if v, ok := have[a.Name]; ok {
			if v != a.Value {
				return nil, fmt.Errorf("%w: namespace attr %q is outside host scope", ErrInvalid, a.Name)
			}
			continue
		}
		out = append(out, a)
	}
	return out, nil
}

// Validate checks that n is non-empty and each attr has a unique name and a
// value, neither holding '.'. Every failure wraps ErrInvalid.
func (n Namespace) Validate() error {
	if len(n) == 0 {
		return fmt.Errorf("%w: namespace is required", ErrInvalid)
	}
	seen := make(map[string]struct{}, len(n))
	for i, a := range n {
		if a.Name == "" || a.Value == "" || strings.Contains(a.Name, ".") || strings.Contains(a.Value, ".") {
			return fmt.Errorf("%w: namespace attr %d (%q=%q): name and value are required and must not contain '.'", ErrInvalid, i, a.Name, a.Value)
		}
		if _, ok := seen[a.Name]; ok {
			return fmt.Errorf("%w: namespace attr %q is duplicated", ErrInvalid, a.Name)
		}
		seen[a.Name] = struct{}{}
	}
	return nil
}

// ParseNamespace builds a Namespace from name, value, name, value, ….
func ParseNamespace(nameValues ...string) (Namespace, error) {
	if len(nameValues)%2 != 0 {
		return nil, fmt.Errorf("%w: namespace name/value pairs are uneven", ErrInvalid)
	}
	ns := make(Namespace, 0, len(nameValues)/2)
	for i := 0; i < len(nameValues); i += 2 {
		ns = append(ns, Attr{Name: nameValues[i], Value: nameValues[i+1]})
	}
	if err := ns.Validate(); err != nil {
		return nil, err
	}
	return ns, nil
}

// ForSession is the host namespace with the session id as the last attribute.
func (host Namespace) ForSession(sessionID string) Namespace {
	return append(host.Clone(), Attr{Name: SessionTailName, Value: sessionID})
}

// Session is the value of n's SessionTailName attr.
func (n Namespace) Session() (string, bool) {
	for _, a := range n {
		if a.Name == SessionTailName {
			return a.Value, true
		}
	}
	return "", false
}
