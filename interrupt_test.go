package tacklr_test

import (
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
)

// TestUserSelection_serializesTheQuestionForTheUser: a user selection
// serializes its question and options, and no choice before an answer;
// as an error it reads as the same question.
func TestUserSelection_serializesTheQuestionForTheUser(t *testing.T) {
	t.Parallel()
	usi := &tacklr.UserSelectionInterrupt{Question: "which?", Options: []tacklr.UserChoice{{Title: "A", IsRecommended: true}, {Title: "B"}}}

	wire, err := usi.Serialize()

	var got map[string]any
	if err := errors.Join(err, json.Unmarshal(wire, &got)); err != nil {
		t.Fatal(err)
	}
	if want := []string{"options", "question"}; !slices.Equal(slices.Sorted(maps.Keys(got)), want) || got["question"] != "which?" {
		t.Fatalf("serialize = %s, want the question and its options only", wire)
	}
	if usi.Error() != string(wire) {
		t.Fatalf("error = %s, want %s", usi.Error(), wire)
	}
}

// TestUserSelection_returnsTheChosenOption: an in-range selectionIdx is
// the chosen option.
func TestUserSelection_returnsTheChosenOption(t *testing.T) {
	t.Parallel()
	usi := &tacklr.UserSelectionInterrupt{Options: []tacklr.UserChoice{{Title: "A"}, {Title: "B"}}}

	err := usi.Return([]byte(`{"selectionIdx":1}`))

	if err != nil || usi.ConfirmedChoice == nil || usi.ConfirmedChoice.Title != "B" {
		t.Fatalf("choose = %v giving %+v, want B", err, usi.ConfirmedChoice)
	}
}

// TestUserSelection_refusesAnInvalidAnswer: an answer that is not JSON,
// has no selectionIdx, has one of the wrong type, or one out of range is
// refused.
func TestUserSelection_refusesAnInvalidAnswer(t *testing.T) {
	t.Parallel()
	for name, answer := range map[string]string{
		"not JSON":        `not-json`,
		"no selectionIdx": `{}`,
		"a wrong type":    `{"selectionIdx":"x"}`,
		"out of range":    `{"selectionIdx":2}`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			usi := &tacklr.UserSelectionInterrupt{Options: []tacklr.UserChoice{{Title: "A"}, {Title: "B"}}}

			err := usi.Return([]byte(answer))

			if err == nil || usi.ConfirmedChoice != nil {
				t.Fatalf("answer %s = %v choosing %+v, want it refused", answer, err, usi.ConfirmedChoice)
			}
		})
	}
}

// TestToolPermission_resolvesEachKindOfAnswer: a permission prompt
// serializes only what the client shows, resolves each default option to
// its kind (allowed or not), and refuses an answer that is not JSON, has no
// or a wrongly typed optionId, or names an unknown option.
func TestToolPermission_resolvesEachKindOfAnswer(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		id, kind string
		allowed  bool
	}{
		{"allow-once", tacklr.PermissionAllowOnce, true},
		{"allow-always", tacklr.PermissionAllowAlways, true},
		{"reject-once", tacklr.PermissionRejectOnce, false},
		{"reject-always", tacklr.PermissionRejectAlways, false},
	} {
		p := &tacklr.ToolPermissionInterrupt{ToolName: "gate", Options: tacklr.DefaultPermissionOptions()}
		payload, _ := json.Marshal(map[string]string{"optionId": tc.id})
		if err := p.Return(payload); err != nil || p.Allowed != tc.allowed || p.SelectedKind != tc.kind || p.SelectedOptionID != tc.id {
			t.Fatalf("%s = %v: allowed=%v kind=%s id=%s", tc.id, err, p.Allowed, p.SelectedKind, p.SelectedOptionID)
		}
		if wire, _ := p.Serialize(); !strings.HasPrefix(string(wire), `{"toolName":"gate","options":[{"optionId":"allow-once"`) || !strings.HasSuffix(string(wire), `"kind":"reject_always"}]}`) {
			t.Fatalf("serialize = %s, want the tool and its options only", wire)
		}
	}
	p := &tacklr.ToolPermissionInterrupt{Options: tacklr.DefaultPermissionOptions()}

	invalid := []error{
		p.Return([]byte(`x`)),
		p.Return([]byte(`{}`)),
		p.Return([]byte(`{"optionId":1}`)),
		p.Return([]byte(`{"optionId":"nope"}`)),
	}

	for i, err := range invalid {
		if !errors.Is(err, tacklr.ErrInvalidPayload) {
			t.Errorf("answer %d = %v, want ErrInvalidPayload", i, err)
		}
	}
	if !strings.Contains(p.Error(), `"options"`) {
		t.Fatalf("error = %q, want the options", p.Error())
	}
}

// TestAuthExpired_namesTheToolAndResumesOnAnyAnswer: an expired credential
// names its tool when it has one and resumes on any answer.
func TestAuthExpired_namesTheToolAndResumesOnAnyAnswer(t *testing.T) {
	t.Parallel()
	empty, named := &tacklr.AuthExpired{}, &tacklr.AuthExpired{Tool: "read"}

	resumed := empty.Return([]byte(`{}`))
	wire, err := named.Serialize()

	if empty.TypeName() != tacklr.TypeAuthExpired || empty.Error() != "credentials expired" || named.Error() != "read: credentials expired" || resumed != nil || err != nil || string(wire) != `{"tool":"read"}` {
		t.Fatalf("auth expired = %q, %q, resume %v, wire %s", empty.Error(), named.Error(), resumed, wire)
	}
}
