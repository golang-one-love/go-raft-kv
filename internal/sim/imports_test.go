package sim

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

var forbiddenDirectImports = []string{
	"net",
	"os",
	"time",
	"context",
	"sync",
	"google.golang.org/grpc",
}

// TestDirectImportBoundaries enforces the layer isolation rule from
// docs/design.md §2 using `go list -f '{{.Imports}}'`: neither internal/raft
// nor internal/node (nor any subpackage under them) may directly import I/O,
// wall-clock, or concurrency packages.
func TestDirectImportBoundaries(t *testing.T) {
	goBin := findGoBinary()
	patterns := []string{
		"github.com/golang-one-love/go-raft-kv/internal/raft/...",
		"github.com/golang-one-love/go-raft-kv/internal/node/...",
	}

	requiredSeen := map[string]bool{
		"github.com/golang-one-love/go-raft-kv/internal/raft": false,
		"github.com/golang-one-love/go-raft-kv/internal/node": false,
	}

	for _, pattern := range patterns {
		listCmd := exec.Command(goBin, "list", pattern)
		pkgOut, err := listCmd.Output()
		if err != nil {
			t.Fatalf("go list %s failed: %v%s", pattern, err, formatExitStderr(err))
		}

		pkgs := strings.Fields(string(pkgOut))
		if len(pkgs) == 0 {
			t.Fatalf("go list %s matched 0 packages", pattern)
		}

		for _, pkg := range pkgs {
			if _, ok := requiredSeen[pkg]; ok {
				requiredSeen[pkg] = true
			}
			cmd := exec.Command(goBin, "list", "-f", "{{.Imports}}", pkg)
			out, err := cmd.Output()
			if err != nil {
				t.Fatalf("go list -f '{{.Imports}}' failed for %s: %v%s", pkg, err, formatExitStderr(err))
			}

			imports := parseGoListSlice(string(out))
			for _, violation := range checkDirectImports(pkg, imports) {
				t.Error(violation)
			}
		}
	}

	for pkg, seen := range requiredSeen {
		if !seen {
			t.Fatalf("expected package %s to be checked by TestDirectImportBoundaries", pkg)
		}
	}
}

func TestCheckDirectImportsAndParsing(t *testing.T) {
	if got := parseGoListSlice("[]\n"); len(got) != 0 {
		t.Fatalf("parseGoListSlice empty: got %v, want empty", got)
	}
	got := parseGoListSlice("[fmt math/rand]\n")
	if len(got) != 2 || got[0] != "fmt" || got[1] != "math/rand" {
		t.Fatalf("parseGoListSlice multi: got %v", got)
	}

	clean := checkDirectImports("internal/raft", []string{"math/rand", "slices"})
	if len(clean) != 0 {
		t.Fatalf("expected 0 violations for allowed imports, got %v", clean)
	}

	bad := checkDirectImports("internal/raft", []string{"math/rand", "time", "sync/atomic", "net/http", "google.golang.org/grpc/codes"})
	if len(bad) != 4 {
		t.Fatalf("expected 4 violations for forbidden imports, got %d: %v", len(bad), bad)
	}
}

func TestIsForbiddenImport(t *testing.T) {
	cases := []struct {
		imp       string
		forbidden string
		want      bool
	}{
		{"net", "net", true},
		{"net/http", "net", true},
		{"os", "os", true},
		{"os/exec", "os", true},
		{"time", "time", true},
		{"context", "context", true},
		{"sync", "sync", true},
		{"sync/atomic", "sync", true},
		{"google.golang.org/grpc", "google.golang.org/grpc", true},
		{"google.golang.org/grpc/codes", "google.golang.org/grpc", true},
		{"math/rand", "net", false},
		{"github.com/golang-one-love/go-raft-kv/internal/raft", "net", false},
		{"contextfree", "context", false},
	}

	for _, tc := range cases {
		if got := isForbiddenImport(tc.imp, tc.forbidden); got != tc.want {
			t.Errorf("isForbiddenImport(%q, %q) = %t, want %t", tc.imp, tc.forbidden, got, tc.want)
		}
	}
}

func checkDirectImports(pkg string, imports []string) []string {
	var violations []string
	for _, imp := range imports {
		for _, forbidden := range forbiddenDirectImports {
			if isForbiddenImport(imp, forbidden) {
				violations = append(violations, fmt.Sprintf("package %s directly imports forbidden package %q (matched rule %q)", pkg, imp, forbidden))
			}
		}
	}
	return violations
}

func parseGoListSlice(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	trimmed = strings.TrimPrefix(trimmed, "[")
	trimmed = strings.TrimSuffix(trimmed, "]")
	return strings.Fields(trimmed)
}

func isForbiddenImport(imp, forbidden string) bool {
	return imp == forbidden || strings.HasPrefix(imp, forbidden+"/")
}

func formatExitStderr(err error) string {
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && len(exitErr.Stderr) > 0 {
		return "\n" + string(exitErr.Stderr)
	}
	return ""
}

func findGoBinary() string {
	if goroot := runtime.GOROOT(); goroot != "" {
		name := "go"
		if runtime.GOOS == "windows" {
			name = "go.exe"
		}
		candidate := filepath.Join(goroot, "bin", name)
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
	}
	return "go"
}
