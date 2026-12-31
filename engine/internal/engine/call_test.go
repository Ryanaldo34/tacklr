package engine_test

import (
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/registry/registrytest"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger/memory"
	"github.com/ryanaldo34/tacklr/engine/internal/model/openai/openaitest"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/hostapi"
	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/vfs/mount"
)

// TestEngine_aSpecialistsToolSeesItsSessionAndItsRootsMounts: a tool a
// specialist calls runs in its own session, under the root of its tree,
// with the folders the root's prompt mounts.
func TestEngine_aSpecialistsToolSeesItsSessionAndItsRootsMounts(t *testing.T) {
	t.Parallel()
	// Arrange
	seen := make(chan agenthost.Session, 1)
	tools := map[string]func(registrytest.Call){
		"spawn_specialist": func(c registrytest.Call) {
			_, err := c.Ask("", agenthost.TypeChildrenSpawn, agenthost.Spawn{Specialist: "researcher", Task: "look", Block: true}, new(hostapi.Job))
			_, _ = c.End(agenthost.End{Error: errorOf(err)})
		},
		"whoami": func(c registrytest.Call) {
			seen <- c.Session
			_, _ = c.End(agenthost.End{Output: "me"})
		},
	}
	model := openaitest.ScriptedURL(t, func(msgs []*message.Message) openaitest.Chunk {
		switch last := openaitest.LastMessage(msgs); {
		case last.Role == message.RoleTool:
			return openaitest.Text("done")
		case last.Content == "look":
			return openaitest.Calls(openaitest.Call("w1", "whoami", `{}`))
		}
		return openaitest.Calls(openaitest.Call("sp1", "spawn_specialist", `{}`))
	})
	L := memory.New()
	e, _ := hostedWith(t, engine.Config{Ledger: L}, model, researching([]string{"spawn_specialist"}, []string{"whoami"}), registrytest.Tools{Tools: tools})
	id := create(t, e, session.Create{})
	auth := session.AuthContext{Bindings: []mount.Binding{{Provider: mount.ProviderGoogleDrive, Params: map[string]string{mount.ParamName: "docs"}}}}

	// Act
	end := last(turn(t, e, id, func() error { return e.Prompt(t.Context(), id, "", session.Prompt{Text: "go", Auth: auth}) }))
	children, err := L.Children(t.Context(), id)

	// Assert
	if end.Type != session.EventComplete || err != nil || len(children) != 1 {
		t.Fatalf("end %+v, children %v %v; want the turn answered by its specialist", end, children, err)
	}
	got := <-seen
	if got.ID != string(children[0]) || got.Root != string(id) || len(got.Mounts) != 1 || got.Mounts[0].Alias()+":"+got.Mounts[0].Provider != "docs:gdrive" {
		t.Fatalf("the tool ran in %+v; want the specialist's session under %s with docs:gdrive", got, id)
	}
}
