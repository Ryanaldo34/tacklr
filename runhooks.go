package tacklr

import (
	"context"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// The requests of the knowledge hooks of an agent host's run, and the
// output of its sandbox hook. A request's Namespace narrows the session's
// scope, the ceiling the engine binds; it cannot change the ceiling's
// values.
type (
	// KnowledgeSearch searches the session's knowledge (SearchKnowledge).
	// With More it is the next page of the call's previous search.
	KnowledgeSearch = agenthost.Search
	// KnowledgeNear limits a search to the records linked to one record.
	KnowledgeNear = agenthost.Near
	// KnowledgeOpen opens one record, part, file or message in full.
	KnowledgeOpen = agenthost.Ref
	// KnowledgeRelated lists what is related to one record. With More it
	// is the next page of the call's previous one.
	KnowledgeRelated = agenthost.Related
	// KnowledgeSave saves a record, or updates the one its Object's ID
	// names.
	KnowledgeSave = agenthost.Save
	// KnowledgeObject is a record to save.
	KnowledgeObject = agenthost.Object
	// KnowledgeLink creates, updates or removes a relation between two
	// records.
	KnowledgeLink = agenthost.Link
	// ScriptOutput is how a script ran: its exit code, whether its output
	// was cut, and its stdout and stderr.
	ScriptOutput = agenthost.Ran
)

// SearchKnowledge searches the session's knowledge. Only an agent host
// that configures knowledge has it.
func (r *runContext) SearchKnowledge(ctx context.Context, q KnowledgeSearch) (knowledge.Page, error) {
	var got agenthost.Page
	err := r.hooks.request(ctx, r.job, agenthost.TypeKnowledgeSearch, q, &got)
	return got.Page, err
}

// OpenKnowledge opens one record, part, file or message of the session's
// knowledge in full.
func (r *runContext) OpenKnowledge(ctx context.Context, q KnowledgeOpen) (knowledge.Opened, error) {
	var got agenthost.Opened
	err := r.hooks.request(ctx, r.job, agenthost.TypeKnowledgeOpen, q, &got)
	return got.Opened, err
}

// RelatedKnowledge lists what is related to one record of the session's
// knowledge.
func (r *runContext) RelatedKnowledge(ctx context.Context, q KnowledgeRelated) (knowledge.Page, error) {
	var got agenthost.Page
	err := r.hooks.request(ctx, r.job, agenthost.TypeKnowledgeRelated, q, &got)
	return got.Page, err
}

// SaveKnowledge saves a record in the session's knowledge, of one of the
// agent host's write kinds, and is the record as it was saved. It is not a
// side effect itself: a run that must not save twice saves in one
// (SideEffect).
func (r *runContext) SaveKnowledge(ctx context.Context, q KnowledgeSave) (knowledge.RichObject, error) {
	var got agenthost.Saved
	err := r.hooks.request(ctx, r.job, agenthost.TypeKnowledgeSave, q, &got)
	return got.Object, err
}

// LinkKnowledge creates, updates or removes a relation between two
// records of the session's knowledge, in its graph, and is their ids. It
// is not a side effect itself, as SaveKnowledge is not.
func (r *runContext) LinkKnowledge(ctx context.Context, q KnowledgeLink) (from, to string, err error) {
	var got agenthost.Linked
	err = r.hooks.request(ctx, r.job, agenthost.TypeKnowledgeLink, q, &got)
	return got.From, got.To, err
}

// RunScript runs the bash script on the session's sandbox worker, with
// the turn's mounts as its workspace. Only an agent host that turns on
// run_command has it. It fails with a *credential.Expired naming the
// folders whose credentials lapsed. It is not a side effect itself: a run
// that must not run its script twice runs it in one (SideEffect).
func (r *runContext) RunScript(ctx context.Context, script string) (ScriptOutput, error) {
	var got ScriptOutput
	err := r.hooks.request(ctx, r.job, agenthost.TypeSandboxRun, agenthost.Script{Script: script}, &got)
	return got, err
}
