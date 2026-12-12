// Package message is the conversation data apps, agent hosts, models and
// the engine exchange: messages, their content parts, and tool calls. It
// is a contract both sides of the link share: data only, on the standard
// library alone.
package message

import (
	"strings"
)

// Role indicates who sent a message.
type Role string

// The roles of a message.
const (
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleReasoning Role = "reasoning"
	RoleSystem    Role = "system"
	RoleDeveloper Role = "developer"
	RoleTool      Role = "tool"
)

// ToolCategory is the kind of work a tool does, which clients show with
// its calls (ToolCall.Category).
type ToolCategory string

// The categories of a tool.
const (
	ToolCategoryRead    ToolCategory = "read"
	ToolCategoryEdit    ToolCategory = "edit"
	ToolCategorySearch  ToolCategory = "search"
	ToolCategoryFetch   ToolCategory = "fetch"
	ToolCategoryThink   ToolCategory = "think"
	ToolCategoryExecute ToolCategory = "execute"
)

// The types of a ContentPart.
const (
	ContentTypeOutputText = "output_text"
	ContentTypeInputText  = "input_text"
	ContentTypeInputImage = "input_image"
	ContentTypeInputFile  = "input_file"
)

// ContentPart is a single content block within a message, discriminated
// by Type: text (output_text, input_text) has Text, an image (input_image)
// has ImageURL, an https URL or a base64 data URL, and a file
// (input_file) has FileData, its base64 Data with its MIMEType or a
// provider's FileID.
type ContentPart struct {
	Type     string    `json:"type"`
	Text     string    `json:"text,omitempty"`
	ImageURL *ImageURL `json:"image_url,omitempty"`
	FileData *FileData `json:"file_data,omitempty"`
}

// ImageURL is an image input by its https URL or a base64 data URL.
type ImageURL struct {
	URL    string `json:"url"`
	Detail string `json:"detail,omitempty"`
}

// FileData is a file input: its base64 Data and MIMEType, or the id of
// a file the provider holds.
type FileData struct {
	FileID   string `json:"file_id,omitempty"`
	Data     string `json:"data,omitempty"`
	MIMEType string `json:"mime_type,omitempty"`
	// Filename is preferred by providers for input_file (e.g. PDF data URLs).
	Filename string `json:"filename,omitempty"`
}

// ToolCall is a model's call of a tool: its id, the tool by its name and
// namespace, and its JSON arguments. The engine presents a call to
// clients with its tool's Title and Category, and a call's result event
// with Failed set when the call failed.
type ToolCall struct {
	ID        string       `json:"id,omitempty"`
	Name      string       `json:"name,omitempty"`
	Namespace string       `json:"namespace,omitempty"`
	Arguments string       `json:"arguments,omitempty"`
	Title     string       `json:"title,omitempty"`
	Category  ToolCategory `json:"category,omitempty"`
	Failed    bool         `json:"failed,omitempty"`
}

// QualifiedName is the name a model calls a tool by: namespace__name for a
// namespaced tool, else name. Model APIs reject '.' in a tool name.
func QualifiedName(namespace, name string) string {
	if namespace == "" {
		return name
	}
	return namespace + "__" + name
}

// SplitQualified is the namespace and name of a QualifiedName.
func SplitQualified(qualified string) (namespace, name string) {
	if ns, n, ok := strings.Cut(qualified, "__"); ok {
		return ns, n
	}
	return "", qualified
}

// Message is the primary conversation unit in the context window.
// It handles both simple text and structured content, tool calls, tool results,
// and reasoning content produced by reasoning models.
// The Role field determines the purpose:
//   - system/developer: system instructions
//   - user: user input (Content or ContentParts)
//   - assistant: model response (Content + optional ToolCalls)
//   - reasoning: model reasoning content (a distinct previous-response item)
//   - tool: result of a tool execution (ToolCallID + Content)
type Message struct {
	Role    Role   `json:"role"`
	Content string `json:"content,omitempty"`

	// MessageID is the provider-assigned identifier for this output item,
	// used when serializing prior assistant or reasoning turns as typed
	// response items.
	MessageID string `json:"message_id,omitempty"`

	// EncryptedContent is the provider's opaque data for a reasoning
	// message. The provider client that wrote it replays it on later
	// requests; nothing else reads it.
	EncryptedContent string `json:"encrypted_content,omitempty"`

	ContentParts []ContentPart `json:"content_parts,omitempty"`
	ToolCalls    []ToolCall    `json:"tool_calls,omitempty"`
	ToolCallID   string        `json:"tool_call_id,omitempty"`
}
