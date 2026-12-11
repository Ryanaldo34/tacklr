package tacklr_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/ryanaldo34/tacklr"
)

type basicArgs struct {
	Name string `json:"name" desc:"The name"`
	Age  int    `json:"age" desc:"The age"`
}

// TestNewTool_panicsOnAnInvalidConfig: a tool without a name, a handler of
// the wrong shape is a programming error.
func TestNewTool_panicsOnAnInvalidConfig(t *testing.T) {
	t.Parallel()
	ok := func(context.Context) (string, error) { return "", nil }
	for name, tc := range map[string]struct {
		cfg  tacklr.ToolConfig
		want string
	}{
		"no name":                       {tacklr.ToolConfig{Handler: ok}, "name is required"},
		"not a function":                {tacklr.ToolConfig{Name: "t", Handler: "not a func"}, "must be a function"},
		"one result":                    {tacklr.ToolConfig{Name: "t", Handler: func() string { return "" }}, "must return"},
		"a second result not an error":  {tacklr.ToolConfig{Name: "t", Handler: func() (string, string) { return "", "" }}, "must return"},
		"arguments not a struct":        {tacklr.ToolConfig{Name: "t", Handler: func(context.Context, string) (string, error) { return "", nil }}, "must be a struct"},
		"too many parameters":           {tacklr.ToolConfig{Name: "t", Handler: func(context.Context, basicArgs, basicArgs, basicArgs) (string, error) { return "", nil }}, "too many parameters"},
		"a parameter not a CallContext": {tacklr.ToolConfig{Name: "t", Handler: func(context.Context, basicArgs, string) (string, error) { return "", nil }}, "want *CallContext"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			defer func() {
				if r := recover(); r == nil || !strings.Contains(fmt.Sprint(r), tc.want) {
					t.Fatalf("panic = %v, want %q", r, tc.want)
				}
			}()
			tacklr.NewTool(tc.cfg)
		})
	}
}
