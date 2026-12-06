package tacklr

import (
	"fmt"

	"github.com/ryanaldo34/tacklr/message"
)

// ValidateMessages validates structural invariants shared by live context and
// a State loaded from the log. An assistant tool call without its result
// is valid: a round's calls get their results, or a cancelled one, when it
// commits.
func ValidateMessages(messages []*message.Message) error {
	for i, m := range messages {
		if m == nil {
			return fmt.Errorf("message %d is nil", i)
		}
		switch m.Role {
		case message.RoleUser, message.RoleAssistant, message.RoleReasoning, message.RoleSystem, message.RoleDeveloper:
			if m.ToolCallID != "" {
				return fmt.Errorf("message %d: role %q cannot have tool_call_id", i, m.Role)
			}
		case message.RoleTool:
			if m.ToolCallID == "" {
				return fmt.Errorf("message %d: tool message requires tool_call_id", i)
			}
		default:
			return fmt.Errorf("message %d: unsupported role %q", i, m.Role)
		}
	}
	return nil
}
