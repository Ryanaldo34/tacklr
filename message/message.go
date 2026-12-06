// Package message is the conversation data hosts, models and the harness
// exchange: messages, their content parts, and tool calls.
package message

import (
	"slices"
	"strings"
)

// Role indicates who sent a message.
type Role string

const (
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
	RoleReasoning Role = "reasoning"
	RoleSystem    Role = "system"
	RoleDeveloper Role = "developer"
	RoleTool      Role = "tool"
)

type ToolCategory string

const (
	ToolCategoryRead    ToolCategory = "read"
	ToolCategoryEdit    ToolCategory = "edit"
	ToolCategorySearch  ToolCategory = "search"
	ToolCategoryFetch   ToolCategory = "fetch"
	ToolCategoryThink   ToolCategory = "think"
	ToolCategoryExecute ToolCategory = "execute"
)

const (
	ContentTypeOutputText = "output_text"
	ContentTypeInputText  = "input_text"
	ContentTypeInputImage = "input_image"
	ContentTypeInputFile  = "input_file"
)

// ContentPart is a single content block within a message.
// Discriminated by Type — oneOf{output_text, input_text, input_image, input_file}.
type ContentPart struct {
	Type     string    `json:"type"`
	Text     string    `json:"text,omitempty"`
	ImageURL *ImageURL `json:"image_url,omitempty"`
	FileData *FileData `json:"file_data,omitempty"`
}

// ImageURL represents an image input by URL or data URI.
type ImageURL struct {
	URL    string `json:"url"`
	Detail string `json:"detail,omitempty"`
}

// FileData represents an image or file input by ID, URL, or base64 data.
type FileData struct {
	FileID   string `json:"file_id,omitempty"`
	URL      string `json:"url,omitempty"`
	Data     string `json:"data,omitempty"`
	MIMEType string `json:"mime_type,omitempty"`
	// Filename is preferred by providers for input_file (e.g. PDF data URLs).
	Filename string `json:"filename,omitempty"`
}

// ToolCall is a model's call of a tool: its id, the tool by its name and
// namespace, and its JSON arguments. The harness presents a call to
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

// MIMETypes are the binary MIME types of m's image and file parts, each
// once, in first-seen order: an image's from its FileData, else from its
// data URL. Text parts and text files have none.
func (m *Message) MIMETypes() []string {
	var out []string
	add := func(mime string) {
		if mime = NormalizeMIME(mime); !IsTextMIME(mime) && !slices.Contains(out, mime) {
			out = append(out, mime)
		}
	}
	for _, p := range m.ContentParts {
		switch p.Type {
		case ContentTypeInputImage:
			if p.FileData != nil && p.FileData.MIMEType != "" {
				add(p.FileData.MIMEType)
				continue
			}
			if p.ImageURL != nil {
				mime, _, _ := ParseDataURL(p.ImageURL.URL)
				add(mime)
			}
		case ContentTypeInputFile:
			if p.FileData != nil {
				add(p.FileData.MIMEType)
			}
		}
	}
	return out
}

// NormalizeMIME lowercases a MIME type and strips parameters (after ';').
func NormalizeMIME(mime string) string {
	mime = strings.TrimSpace(strings.ToLower(mime))
	if before, _, ok := strings.Cut(mime, ";"); ok {
		mime = strings.TrimSpace(before)
	}
	return mime
}

// IsTextMIME is true for empty and text/* types (always model-safe as text).
func IsTextMIME(mime string) bool {
	mime = NormalizeMIME(mime)
	return mime == "" || strings.HasPrefix(mime, "text/")
}

// ParseDataURL is the MIME type (NormalizeMIME) and the data of a data:
// URL, and whether the data is base64. Any other URL has none.
func ParseDataURL(u string) (mime, data string, isBase64 bool) {
	rest, ok := strings.CutPrefix(strings.TrimSpace(u), "data:")
	if !ok {
		return "", "", false
	}
	meta, data, _ := strings.Cut(rest, ",")
	meta, isBase64 = strings.CutSuffix(meta, ";base64")
	return NormalizeMIME(meta), data, isBase64
}

// DataURL builds a data:<mime>;base64,<data> URL. data may already be a data URL.
func DataURL(mime, data string) string {
	data = strings.TrimSpace(data)
	if strings.HasPrefix(data, "data:") {
		return data
	}
	mime = NormalizeMIME(mime)
	if mime == "" {
		mime = "application/octet-stream"
	}
	return "data:" + mime + ";base64," + strings.TrimSpace(data)
}
