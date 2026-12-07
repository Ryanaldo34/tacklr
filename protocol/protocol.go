// Package protocol holds the language-neutral data of the agent host link, for
// every SDK: builtins.json, the definitions of the built-in tools and the
// system prompt sections.
package protocol

import _ "embed"

// Builtins is builtins.json.
//
//go:embed builtins.json
var Builtins []byte
