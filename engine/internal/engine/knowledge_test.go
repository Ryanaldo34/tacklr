package engine_test

import (
	"encoding/json"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// idOf is the id of the record a save result holds.
func idOf(t *testing.T, result string) string {
	var saved struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(result), &saved); err != nil || saved.ID == "" {
		t.Errorf("save result %q holds no record: %v", result, err)
	}
	return saved.ID
}

// knows are the agent host's knowledge tools: each sends its knowledge
// hook with the call's arguments, and ends its call with the hook's
// result, as indented JSON; save sends the record its arguments describe,
// and ends with the record it saved.
func knows() map[string]func(registrytest.Call) {
	return map[string]func(registrytest.Call){
		"save": asks(agenthost.TypeKnowledgeSave, func(args []byte) any {
			var a struct {
				Namespace            knowledge.Namespace
				Kind, Title, Content string
			}
			_ = json.Unmarshal(args, &a)
			return agenthost.Save{Namespace: a.Namespace, Object: agenthost.Object{Kind: a.Kind, Title: a.Title, Content: a.Content}}
		}, func(s agenthost.Saved) any { return s.Object }),
		"search":  asks(agenthost.TypeKnowledgeSearch, decoded[agenthost.Search], func(p agenthost.Page) any { return p.Page }),
		"related": asks(agenthost.TypeKnowledgeRelated, decoded[agenthost.Related], func(p agenthost.Page) any { return p.Page }),
		"open":    asks(agenthost.TypeKnowledgeOpen, decoded[agenthost.Ref], func(o agenthost.Opened) any { return o.Opened }),
		"link":    asks(agenthost.TypeKnowledgeLink, decoded[agenthost.Link], func(l agenthost.Linked) any { return l }),
	}
}

// asks is a tool of the agent host that sends the hook typ with the body
// of its call's arguments, and ends its call with out of the hook's
// result, as indented JSON, or with the hook's error.
func asks[R any](typ string, body func(args []byte) any, out func(R) any) func(registrytest.Call) {
	return func(c registrytest.Call) {
		var got R
		if _, err := c.Ask("", typ, body([]byte(c.Call.Arguments)), &got); err != nil {
			_, _ = c.End(agenthost.End{Error: agenthost.ErrorOf(err)})
			return
		}
		raw, _ := json.MarshalIndent(out(got), "", "  ")
		_, _ = c.End(agenthost.End{Output: string(raw)})
	}
}

// decoded is the B the call's arguments args hold.
func decoded[B any](args []byte) any {
	var b B
	_ = json.Unmarshal(args, &b)
	return b
}
