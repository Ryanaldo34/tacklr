package engine

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/engine/internal/ledger"
	"github.com/ryanaldo34/tacklr/session"
)

// TestMessages_eachEventIsKeyedByItsRootAndNamedByItsSessionAndSeq: each
// event is a message keyed by the root of its tree and named by its
// session and seq, with its session, root and seq; one too large for the
// bus is its seq alone, omitted; an entry that is no event fails.
func TestMessages_eachEventIsKeyedByItsRootAndNamedByItsSessionAndSeq(t *testing.T) {
	t.Parallel()
	// Arrange
	entries := []ledger.Entry{
		{Seq: 3, Kind: kindEvent, Value: encode(session.Event{Type: session.EventMessage, Content: "hello"})},
		{Seq: 5, Kind: kindEvent, Value: encode(session.Event{Type: session.EventMessage, Content: strings.Repeat("x", bus.MaxBody)})},
	}

	// Act
	msgs, err := messages("child", "root", entries)
	_, broken := messages("child", "root", []ledger.Entry{{Seq: 7, Kind: kindEvent, Value: []byte("{")}})

	// Assert
	got := make([]session.Published, len(msgs))
	for i, m := range msgs {
		if err := json.Unmarshal(m.Body, &got[i]); err != nil {
			t.Fatal(err)
		}
		if m.Key != bus.Token("root") || m.ID != bus.Token("child", []string{"3", "5"}[i]) || len(m.Body) > bus.MaxBody {
			t.Fatalf("message %d keyed %s named %s in %d bytes; want it keyed by root, named by child and its seq", i, m.Key, m.ID, len(m.Body))
		}
	}
	if err != nil || len(got) != 2 || got[0].Event == nil || got[0].Event.Content != "hello" || got[0].Session != "child" || got[0].Root != "root" || got[0].Seq != 3 {
		t.Fatalf("messages %+v %v; want the event of child of root at seq 3", got, err)
	}
	if !got[1].Omitted || got[1].Event != nil || got[1].Seq != 5 || broken == nil {
		t.Fatalf("the long event %+v, an entry that is no event %v; want seq 5 omitted, and the entry refused", got[1], broken)
	}
}
