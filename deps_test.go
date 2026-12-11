package tacklr_test

import (
	"os/exec"
	"slices"
	"strings"
	"testing"
)

// TestRoot_linksNoEngineCode: the packages an agent host links with the
// SDK are the SDK's own and the wire and data packages it shares with the
// engine; none of the engine's.
func TestRoot_linksNoEngineCode(t *testing.T) {
	t.Parallel()
	// Arrange
	const module = "github.com/ryanaldo34/tacklr"
	want := []string{
		module,
		module + "/credential",
		module + "/internal/builtins",
		module + "/internal/httpstatus",
		module + "/internal/rest",
		module + "/internal/wire/agenthost",
		module + "/internal/wire/fault",
		module + "/internal/wire/frame",
		module + "/internal/wire/hostapi",
		module + "/internal/wire/knowledge",
		module + "/message",
		module + "/protocol",
		module + "/session",
		module + "/skills",
		module + "/telemetry",
		module + "/telemetry/credtrace",
		module + "/vfs/mount",
	}

	// Act
	out, err := exec.CommandContext(t.Context(), "go", "list", "-deps", ".").Output()

	// Assert
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for dep := range strings.FieldsSeq(string(out)) {
		if dep == module || strings.HasPrefix(dep, module+"/") {
			got = append(got, dep)
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("the root links %q; want %q", got, want)
	}
}

// TestBuiltins_areTheRootsAlone: the built-ins' definitions are the SDK
// root's alone; the engine and every other package import none of them.
func TestBuiltins_areTheRootsAlone(t *testing.T) {
	t.Parallel()
	// Arrange
	const module = "github.com/ryanaldo34/tacklr"
	builtins := []string{module + "/internal/builtins", module + "/protocol"}
	want := []string{
		module + " imports " + module + "/internal/builtins",
		module + "/internal/builtins imports " + module + "/protocol",
	}

	// Act
	out, err := exec.CommandContext(t.Context(), "go", "list", "-f", `{{.ImportPath}}{{range .Imports}} {{.}}{{end}}`, "./...").Output()

	// Assert
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for line := range strings.Lines(string(out)) {
		fields := strings.Fields(line)
		for _, imported := range fields[1:] {
			if slices.Contains(builtins, imported) {
				got = append(got, fields[0]+" imports "+imported)
			}
		}
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("the built-ins' importers are %q; want %q", got, want)
	}
}
