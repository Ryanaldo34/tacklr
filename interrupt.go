package tacklr

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

var (
	ErrInterruptNotFound = errors.New("interrupt not found")
	ErrInvalidPayload    = errors.New("invalid payload")
)

// Interrupt represents a pending interrupt in an agent workflow requesting
// the user for additional input or approval. Implementations must also
// satisfy the error interface so they can be returned from tool handlers
// and detected via errors.As.
type Interrupt interface {
	// TypeName returns a stable, unique name for this interrupt type: the
	// type the client reads its park as.
	TypeName() string
	// Serialize the interrupt to a byte slice for transmission.
	Serialize() ([]byte, error)
	// Return the interrupt to the agent workflow with a serialized
	// payload of the interrupt result.
	Return([]byte) error
	// Error makes Interrupt compatible with the error interface.
	Error() string
}

type UserChoice struct {
	Title         string `json:"title"`
	Description   string `json:"description"`
	IsRecommended bool   `json:"isRecommended"`
}

type UserSelectionInterrupt struct {
	Question        string       `json:"question,omitempty"`
	Options         []UserChoice `json:"options"`
	ConfirmedChoice *UserChoice  `json:"confirmedChoice,omitempty"`
}

func (c *UserSelectionInterrupt) TypeName() string {
	return "user_selection_choice"
}

func (c *UserSelectionInterrupt) Serialize() ([]byte, error) {
	return json.Marshal(c)
}

// Return confirms the option the payload's selectionIdx picks. A payload
// that is not JSON, has no selectionIdx, or picks no option fails with
// ErrInvalidPayload.
func (c *UserSelectionInterrupt) Return(payload []byte) error {
	var selection struct {
		SelectionIdx *int `json:"selectionIdx"`
	}
	if err := json.Unmarshal(payload, &selection); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidPayload, err)
	}
	switch i := selection.SelectionIdx; {
	case i == nil:
		return fmt.Errorf("%w: missing required field: selectionIdx", ErrInvalidPayload)
	case *i < 0 || *i >= len(c.Options):
		return fmt.Errorf("%w: selectionIdx %d out of range [0, %d)", ErrInvalidPayload, *i, len(c.Options))
	default:
		c.ConfirmedChoice = &c.Options[*i]
	}
	return nil
}

func (c *UserSelectionInterrupt) Error() string {
	b, _ := json.Marshal(c) // value type always marshals
	return string(b)
}

// TypeAuthExpired parks a tool call until the host rebinds credentials on Resume.Auth.
const TypeAuthExpired = "auth_expired"

// AuthExpired is raised when a tool or VFS mount unwraps to expired credentials.
// Return is a no-op; tokens travel on Resume.Auth, not the interrupt payload.
type AuthExpired struct {
	Tool     string `json:"tool,omitempty"`
	Provider string `json:"provider,omitempty"`
}

func (p *AuthExpired) TypeName() string { return TypeAuthExpired }

func (p *AuthExpired) Serialize() ([]byte, error) {
	return json.Marshal(p)
}

func (p *AuthExpired) Return([]byte) error { return nil }

func (p *AuthExpired) Error() string {
	if p != nil && p.Tool != "" {
		return p.Tool + ": credentials expired"
	}
	return "credentials expired"
}

// The kinds of a PermissionOption.
const (
	PermissionAllowOnce    = "allow_once"
	PermissionAllowAlways  = "allow_always"
	PermissionRejectOnce   = "reject_once"
	PermissionRejectAlways = "reject_always"
)

// PermissionOption is a single choice offered when a tool requires user approval.
// The answer to a ToolPermissionInterrupt names one by OptionID.
type PermissionOption struct {
	OptionID string `json:"optionId"`
	Name     string `json:"name"`
	Kind     string `json:"kind"`
}

// DefaultPermissionOptions are the standard permission choices.
func DefaultPermissionOptions() []PermissionOption {
	return []PermissionOption{
		{OptionID: "allow-once", Name: "Allow once", Kind: PermissionAllowOnce},
		{OptionID: "allow-always", Name: "Allow always", Kind: PermissionAllowAlways},
		{OptionID: "reject-once", Name: "Reject", Kind: PermissionRejectOnce},
		{OptionID: "reject-always", Name: "Reject always", Kind: PermissionRejectAlways},
	}
}

// ToolPermissionInterrupt asks the user to approve or reject a tool call.
type ToolPermissionInterrupt struct {
	ToolName string             `json:"toolName,omitempty"`
	Title    string             `json:"title,omitempty"` // human-readable invocation label
	Options  []PermissionOption `json:"options"`

	// Set by Return after the consumer selects an option. Serialize omits
	// them so the client park payload stays unanswered.
	SelectedOptionID string `json:"selectedOptionId,omitempty"`
	SelectedKind     string `json:"selectedKind,omitempty"`
	Allowed          bool   `json:"allowed,omitempty"`
}

func (p *ToolPermissionInterrupt) TypeName() string { return "tool_permission" }

func (p *ToolPermissionInterrupt) Serialize() ([]byte, error) {
	return json.Marshal(struct {
		ToolName string             `json:"toolName,omitempty"`
		Title    string             `json:"title,omitempty"`
		Options  []PermissionOption `json:"options"`
	}{ToolName: p.ToolName, Title: p.Title, Options: p.Options})
}

// Return records the option the payload's optionId names. A payload that
// is not JSON, has no optionId, or names no offered option fails with
// ErrInvalidPayload.
func (p *ToolPermissionInterrupt) Return(payload []byte) error {
	var res struct {
		OptionID *string `json:"optionId"`
	}
	if err := json.Unmarshal(payload, &res); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidPayload, err)
	}
	if res.OptionID == nil {
		return fmt.Errorf("%w: missing required field: optionId", ErrInvalidPayload)
	}
	i := slices.IndexFunc(p.Options, func(o PermissionOption) bool { return o.OptionID == *res.OptionID })
	if i < 0 {
		return fmt.Errorf("%w: unknown optionId %q", ErrInvalidPayload, *res.OptionID)
	}
	opt := p.Options[i]
	p.SelectedOptionID, p.SelectedKind = opt.OptionID, opt.Kind
	p.Allowed = opt.Kind == PermissionAllowOnce || opt.Kind == PermissionAllowAlways
	return nil
}

func (p *ToolPermissionInterrupt) Error() string {
	b, _ := json.Marshal(p) // value type always marshals
	return string(b)
}
