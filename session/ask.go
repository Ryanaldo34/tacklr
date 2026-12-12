package session

// Ask is what a parked tool call asks its user, exactly one of: permission
// to run its tool, or a question. CallID is the call's id: a Resume answers
// the ask by it.
type Ask struct {
	CallID     string         `json:"callId"`
	Permission *PermissionAsk `json:"permission,omitempty"`
	Question   *QuestionAsk   `json:"question,omitempty"`
}

// Kind is "permission" or "question".
func (a Ask) Kind() string {
	if a.Permission != nil {
		return "permission"
	}
	return "question"
}

// PermissionAsk asks to run Tool, the name the model called it by, on the
// invocation Title names, for the Reason the middleware that asked gave.
// Its answer is one of the PermissionOptions.
type PermissionAsk struct {
	Tool   string `json:"tool"`
	Title  string `json:"title,omitempty"`
	Reason string `json:"reason,omitempty"`
}

// PermissionOption is an answer to a PermissionAsk. An always-answer is
// remembered for the tool for the session's life.
type PermissionOption string

// The answers to a PermissionAsk.
const (
	AllowOnce    PermissionOption = "allow_once"
	AllowAlways  PermissionOption = "allow_always"
	RejectOnce   PermissionOption = "reject_once"
	RejectAlways PermissionOption = "reject_always"
)

// QuestionAsk is the model's question, with the choices it offers, if
// any. The user answers with a choice or with text of their own.
type QuestionAsk struct {
	Text    string   `json:"text"`
	Choices []string `json:"choices,omitempty"`
}

// Answer is the user's answer to an Ask. A permission's answer is Option,
// and Text an optional note the model gets with a rejection. A question's
// is Choice, the index of one of its choices, or Text.
type Answer struct {
	Option PermissionOption `json:"option,omitempty"`
	Choice *int             `json:"choice,omitempty"`
	Text   string           `json:"text,omitempty"`
}
