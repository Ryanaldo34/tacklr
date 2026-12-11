// Package builtins is the built-in tools' shared definitions, loaded from
// protocol/builtins.json: the groups an SDK turns on, each tool's model
// definition, and the system prompt sections.
package builtins

import (
	"fmt"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/frame"
	"github.com/ryanaldo34/tacklr/protocol"
)

// Data is builtins.json. Order is the order of a system prompt's sections.
type Data struct {
	Groups   map[string]Group   `json:"groups"`
	Tools    map[string]Tool    `json:"tools"`
	Sections map[string]Section `json:"sections"`
	Order    []string           `json:"order"`
}

// Group is a set of built-in tools turned on together, and the prompt
// sections that come with them. Requires names the agent host config the group
// needs: manifest fields (knowledge, graph, sandbox, specialists,
// write_kinds) or SDK-only config (exa, skills); ToolRequires names what
// one tool of it needs besides. PlanLock is whether the group's tools lock
// write tools until a plan exists.
type Group struct {
	Requires     []string            `json:"requires,omitempty"`
	Tools        []string            `json:"tools"`
	Sections     []string            `json:"sections,omitempty"`
	PlanLock     bool                `json:"plan_lock,omitempty"`
	ToolRequires map[string][]string `json:"tool_requires,omitempty"`
}

// Tool is a built-in tool's definition for the model and for clients.
type Tool struct {
	Title       string         `json:"title"`
	Description string         `json:"description"`
	Category    string         `json:"category,omitempty"`
	Access      []string       `json:"access"`
	TimeoutMS   int            `json:"timeout_ms,omitempty"`
	Parallel    bool           `json:"parallel"`
	Strict      bool           `json:"strict"`
	Schema      map[string]any `json:"schema"`
}

// Section is a system prompt section. Its text holds slots: {group}, filled
// with With[group] when the group is on and else empty, and {Value}, filled
// with the value the SDK gives for it. A section with a Value is left out
// when that value is empty.
type Section struct {
	Text  string            `json:"text"`
	With  map[string]string `json:"with,omitempty"`
	Value string            `json:"value,omitempty"`
}

// Load decodes builtins.json. The file is embedded and checked by this
// package's tests, so a file that does not decode is a build defect: Load
// panics with its error.
func Load() Data {
	var d Data
	if err := frame.Decode(protocol.Builtins, &d); err != nil {
		panic(err)
	}
	return d
}

// Prompt is the system prompt sections of an agent whose groups on are on,
// with values for the sections' value slots, in Order. A section of a group
// that is off is left out.
func (d Data) Prompt(on map[string]bool, values map[string]string) []agenthost.Section {
	owner := map[string]string{}
	for name, g := range d.Groups {
		for _, s := range g.Sections {
			owner[s] = name
		}
	}
	var sections []agenthost.Section
	for _, name := range d.Order {
		s := d.Sections[name]
		if g, ok := owner[name]; ok && !on[g] || s.Value != "" && values[s.Value] == "" {
			continue
		}
		text := s.Text
		for g, with := range s.With {
			if !on[g] {
				with = ""
			}
			text = strings.ReplaceAll(text, "{"+g+"}", with)
		}
		if s.Value != "" {
			text = strings.ReplaceAll(text, "{"+s.Value+"}", values[s.Value])
		}
		sections = append(sections, agenthost.Section{Name: name, Text: text})
	}
	return sections
}

// FormatPlan is todos as list_plan returns them and a handoff quotes
// them: numbered, each todo with its status and description.
func FormatPlan(todos []agenthost.Todo) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Active plan (%d todos):\n", len(todos))
	for i, todo := range todos {
		fmt.Fprintf(&b, "%d. [%s] %s\n", i+1, todo.Status, todo.Title)
		if todo.Description != "" {
			fmt.Fprintf(&b, "   Description: %s\n", todo.Description)
		}
	}
	return strings.TrimRight(b.String(), "\n")
}
