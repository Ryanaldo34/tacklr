package tacklr

import (
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/message"
)

// TestKnowledgeTools_sendTheirRequestAndSayWhatTheEngineAnswered: each
// knowledge tool sends its arguments, trimmed, as its hook's request, and
// its output is the engine's answer as indented JSON; link's names the
// relation it linked.
func TestKnowledgeTools_sendTheirRequestAndSayWhatTheEngineAnswered(t *testing.T) {
	t.Parallel()
	host := AgentHost{Knowledge: &Knowledge{
		Store: KnowledgeBackend{Kind: "memory"}, Graph: &KnowledgeBackend{Kind: "memory"},
		Namespace: knowledge.Namespace{{Name: "org", Value: "acme"}}, Kinds: knowledge.KindCatalog{"note": {Kind: "note"}}, WriteKinds: []string{"note"},
	}}
	page := agenthost.Page{Page: knowledge.Page{More: true}}
	note := knowledge.RichObject{Kind: "note", Title: "Renewal"}
	for name, tc := range map[string]struct {
		args, hook, request string
		answer              any
		output              string
	}{
		"search":  {`{"query":"renewals","kind":"note"}`, agenthost.TypeKnowledgeSearch, `{"query":"renewals","kind":"note"}`, page, `"more": true`},
		"open":    {`{"ref":"n1"}`, agenthost.TypeKnowledgeOpen, `{"ref":"n1"}`, agenthost.Opened{Opened: knowledge.Opened{Object: note}}, `"title": "Renewal"`},
		"related": {`{"ref":"n1","direction":"out"}`, agenthost.TypeKnowledgeRelated, `{"ref":"n1","direction":"out"}`, page, `"more": true`},
		"save": {
			`{"kind":" note ","title":" Renewal ","summary":" due ","content":"Q3","id":" "}`, agenthost.TypeKnowledgeSave,
			`{"object":{"kind":"note","title":"Renewal","summary":"due","content":"Q3"}}`, agenthost.Saved{Object: note}, `"title": "Renewal"`,
		},
		"link": {
			`{"from":"n1","to":"n2","relation":" about ","note":" why "}`, agenthost.TypeKnowledgeLink,
			`{"from":"n1","to":"n2","relation":"about","note":"why"}`, agenthost.Linked{From: "id1", To: "id2"},
			"{\n  \"from\": \"id1\",\n  \"to\": \"id2\",\n  \"relation\": \"about\",\n  \"linked\": true,\n  \"note\": \"why\"\n}",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got, sent := called(t, host, message.ToolCall{ID: "c1", Name: name, Arguments: tc.args}, map[string]any{tc.hook: tc.answer})

			if sent[tc.hook] != tc.request || !strings.Contains(got, tc.output) {
				t.Fatalf("%s sent %s and answered %q; want %s and %q", name, sent[tc.hook], got, tc.request, tc.output)
			}
		})
	}
}
