package brain_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// TestEngine_auditRecordsEveryServedReadAndWrite: each served read and write
// records its audit event, with the scope, the principals, the session, the
// object ids and the count.
func TestEngine_auditRecordsEveryServedReadAndWrite(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var events []brain.AuditEvent
	record := func(_ context.Context, ev brain.AuditEvent) error {
		events = append(events, ev)
		return nil
	}
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithAudit(record), brain.WithGraph(memoryGraph()))
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: tenant(t), Principals: []string{"user:ann"}, SessionID: "s1"}
	doc, err := eng.PutTree(ctx, scope, brain.Object{Kind: "Document", Title: "Roadmap"}, brain.Parts(brain.Object{Kind: "Chunk", Content: "launch plan"}))
	if err != nil {
		t.Fatal(err)
	}
	other := save(t, eng, scope, brain.Object{Kind: "Person", Title: "Ann"})
	var page knowledge.Page

	for _, step := range []struct {
		op   brain.AuditOp
		call func()
	}{
		{brain.AuditLink, func() { _ = eng.Link(ctx, scope, brain.LinkRequest{From: doc.ID, To: other.ID, Relation: "about"}) }},
		{brain.AuditUnlink, func() {
			_ = eng.Link(ctx, scope, brain.LinkRequest{From: doc.ID, To: other.ID, Relation: "about", Remove: true})
		}},
		{brain.AuditRead, func() { page, _, _ = eng.Search(ctx, scope, brain.SearchRequest{Query: "launch"}) }},
		{brain.AuditRead, func() { _, _ = eng.Open(ctx, scope, doc.ID) }},
		{brain.AuditRead, func() { _, _ = eng.Get(ctx, scope, doc.ID) }},
		{brain.AuditRead, func() { _, _, _ = eng.Related(ctx, scope, brain.RelatedRequest{ID: doc.ID}) }},
		{brain.AuditSessionSave, func() {
			_ = eng.SaveSessionMessages(ctx, scope.Namespace, "s1", uuid.New(), []brain.SessionMessage{{ID: uuid.New(), Role: "user", SearchText: "hi"}})
		}},
		{brain.AuditDelete, func() { _ = eng.SoftDelete(ctx, scope, other.ID) }},
		{brain.AuditPurge, func() { _, _ = eng.PurgeDeleted(ctx, scope, time.Now().Add(time.Minute)) }},
		{brain.AuditErase, func() { _ = eng.Erase(ctx, scope) }},
	} {
		before := len(events)
		step.call()
		if !slices.ContainsFunc(events[before:], func(ev brain.AuditEvent) bool { return ev.Op == step.op }) {
			t.Errorf("call %d recorded %v, want a %s event", len(events), events[before:], step.op)
		}
	}

	put := events[0]
	if put.Op != brain.AuditPut || !put.Namespace.Equal(scope.Namespace) || !slices.Equal(put.Principals, scope.Principals) ||
		put.SessionID != "s1" || !slices.Equal(put.ObjectIDs, []uuid.UUID{doc.ID}) {
		t.Errorf("put tree event = %+v", put)
	}
	if len(slices.Collect(page.Results.Objects())) != 1 || !slices.ContainsFunc(events, func(ev brain.AuditEvent) bool {
		return ev.Op == brain.AuditRead && slices.Equal(ev.ObjectIDs, []uuid.UUID{slices.Collect(page.Results.Objects())[0].ID})
	}) {
		t.Errorf("no read event lists the search result %v", slices.Collect(page.Results.Objects()))
	}
	if !slices.ContainsFunc(events, func(ev brain.AuditEvent) bool { return ev.Op == brain.AuditPurge && ev.Count == 3 }) {
		t.Error("purge event does not count the deleted object and the saved window with its message")
	}
}

// TestEngine_aFailedAuditRecordFailsEveryServedReadAndWrite: when the audit
// log fails, every served read and write returns its error.
func TestEngine_aFailedAuditRecordFailsEveryServedReadAndWrite(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	var down atomic.Bool
	record := func(context.Context, brain.AuditEvent) error {
		if down.Load() {
			return errors.New("audit store down")
		}
		return nil
	}
	eng, err := brain.NewEngine(brain.NewMemoryStore(), brain.WithAudit(record), brain.WithGraph(memoryGraph()))
	if err != nil {
		t.Fatal(err)
	}
	scope := brain.Scope{Namespace: tenant(t)}
	var docs []brain.Object
	for _, title := range []string{"Roadmap", "Launch review"} {
		doc, err := eng.PutTree(ctx, scope, brain.Object{Kind: "Document", Title: title}, brain.Parts(brain.Object{Kind: "Chunk", Content: "launch plan"}))
		if err != nil {
			t.Fatal(err)
		}
		docs = append(docs, doc)
	}
	owner := save(t, eng, scope, brain.Object{Kind: "Person", Title: "Ann"})
	link(t, eng, scope, docs[0].ID, owner.ID, "about", "launch owner")
	_, firstRest, err := eng.Search(ctx, scope, brain.SearchRequest{Query: "launch", Limit: 1})
	if err != nil {
		t.Fatal(err)
	}
	down.Store(true)

	errs := map[string]error{"link": eng.Link(ctx, scope, brain.LinkRequest{From: docs[1].ID, To: owner.ID, Relation: "about"})}
	_, errs["get"] = eng.Get(ctx, scope, docs[0].ID)
	_, errs["open"] = eng.Open(ctx, scope, docs[0].ID)
	_, _, errs["search"] = eng.Search(ctx, scope, brain.SearchRequest{Query: "launch"})
	_, _, errs["next"] = eng.Next(ctx, scope, firstRest, 1)
	_, _, errs["related"] = eng.Related(ctx, scope, brain.RelatedRequest{ID: docs[0].ID})
	_, errs["save"] = eng.Save(ctx, scope, brain.Object{Kind: "Note"})

	for name, err := range errs {
		if err == nil || !strings.Contains(err.Error(), "audit store down") {
			t.Errorf("%s with a failing audit log = %v", name, err)
		}
	}
}
