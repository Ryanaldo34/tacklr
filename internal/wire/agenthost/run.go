package agenthost

import "github.com/ryanaldo34/tacklr/internal/wire/knowledge"

// Search is the body of knowledge.search: what to find, in the session's
// knowledge narrowed by Namespace. With More it is the next page of the
// call's previous search.
type Search struct {
	Namespace knowledge.Namespace `json:"namespace,omitempty"`
	Query     string              `json:"query,omitempty"`
	Kind      string              `json:"kind,omitempty"`
	Within    string              `json:"within,omitempty"`
	Filters   map[string]any      `json:"filters,omitempty"`
	Near      *Near               `json:"near,omitempty"`
	Limit     int                 `json:"limit,omitempty"`
	More      bool                `json:"more,omitempty"`
}

// Near limits a search to the records linked to the record Ref, up to
// Depth links away, over Relations (empty: every one).
type Near struct {
	Ref       string   `json:"ref"`
	Relations []string `json:"relations,omitempty"`
	Depth     int      `json:"depth,omitempty"`
}

// Ref is the body of knowledge.open: the record, part, file or message
// Ref names, by UUID or vfs path.
type Ref struct {
	Namespace knowledge.Namespace `json:"namespace,omitempty"`
	Ref       string              `json:"ref"`
}

// Related is the body of knowledge.related: what is related to the record
// Ref names. With More it is the next page of the call's previous one.
type Related struct {
	Namespace knowledge.Namespace `json:"namespace,omitempty"`
	Ref       string              `json:"ref"`
	Relations []string            `json:"relations,omitempty"`
	Direction string              `json:"direction,omitempty"`
	Depth     int                 `json:"depth,omitempty"`
	Kind      string              `json:"kind,omitempty"`
	Status    string              `json:"status,omitempty"`
	Limit     int                 `json:"limit,omitempty"`
	More      bool                `json:"more,omitempty"`
}

// Save is the body of knowledge.save: the record to save, or to update
// when it has an ID.
type Save struct {
	Namespace knowledge.Namespace `json:"namespace,omitempty"`
	Object    Object              `json:"object"`
}

// Object is a record to save.
type Object struct {
	ID         string         `json:"id,omitempty"`
	Kind       string         `json:"kind"`
	Title      string         `json:"title"`
	Summary    string         `json:"summary,omitempty"`
	Content    string         `json:"content,omitempty"`
	Properties map[string]any `json:"properties,omitempty"`
}

// Link is the body of knowledge.link: the relation from one record to
// another to create, update, or with Remove remove.
type Link struct {
	Namespace knowledge.Namespace `json:"namespace,omitempty"`
	From      string              `json:"from"`
	To        string              `json:"to"`
	Relation  string              `json:"relation"`
	Note      string              `json:"note,omitempty"`
	Role      string              `json:"role,omitempty"`
	Remove    bool                `json:"remove,omitempty"`
}

// Narrowing is the namespace a knowledge request narrows the session's
// scope with.
func (b Search) Narrowing() knowledge.Namespace { return b.Namespace }

// Narrowing is the namespace a knowledge request narrows the session's
// scope with.
func (b Ref) Narrowing() knowledge.Namespace { return b.Namespace }

// Narrowing is the namespace a knowledge request narrows the session's
// scope with.
func (b Related) Narrowing() knowledge.Namespace { return b.Namespace }

// Narrowing is the namespace a knowledge request narrows the session's
// scope with.
func (b Save) Narrowing() knowledge.Namespace { return b.Namespace }

// Narrowing is the namespace a knowledge request narrows the session's
// scope with.
func (b Link) Narrowing() knowledge.Namespace { return b.Namespace }

// Page is the result of knowledge.search and knowledge.related.
type Page struct {
	Page knowledge.Page `json:"page"`
}

// Opened is the result of knowledge.open.
type Opened struct {
	Opened knowledge.Opened `json:"opened"`
}

// Saved is the result of knowledge.save: the record as it was saved.
type Saved struct {
	Object knowledge.RichObject `json:"object"`
}

// Linked is the result of knowledge.link: the ids of the two records.
type Linked struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// Script is the body of sandbox.run: the bash script to run.
type Script struct {
	Script string `json:"script"`
}

// Ran is the result of sandbox.run: the script's exit code, whether its
// output was cut, and its stdout and stderr.
type Ran struct {
	Exit      int    `json:"exit"`
	Truncated bool   `json:"truncated"`
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
}
