package utils

import (
	"path/filepath"
	"strings"
	"testing"
)

// hostileNames is the one table of hostile names. A name means different
// things at different sinks, so each sink has its own column:
//   - within: the name joined onto a folder stays inside it (Within,
//     allowRoot false). A nested name is inside; a sink that wants exactly
//     one element checks that too.
//   - element: the name is one plain path element (IsPathElement), the rule
//     for categories and for names joined where nesting is not allowed.
//
// Either way, PathElementName must turn every name into one element.
var hostileNames = []struct {
	label, name     string
	within, element bool
}{
	{"climb", "../x", false, false},
	{"parent", "..", false, false},
	{"dot", ".", false, false},
	{"empty", "", false, false},
	{"climb inside nesting", "a/../../x", false, false},
	{"nesting back to the folder", "a/..", false, false},
	{"absolute", "/abs", true, false},
	{"nested", "a/b", true, false},
	{"backslash", `a\b`, true, false},
	{"drive colon", "c:d", true, true},
	{"NUL", "a\x00b", true, false},
	{"over 255 bytes", strings.Repeat("n", 300), true, true},
	{"escaped slash", "a%2Fb", true, true},
	{"division slash", "a∕b", true, true},
	{"fullwidth slash", "a／b", true, true},
	{"two leading dots", "..foo", true, true},
	{"dots inside", "a..b.mkv", true, true},
	{"plain", "Movie.2020.mkv", true, true},
}

func TestHostileNameTable(t *testing.T) {
	root := filepath.Join(t.TempDir(), "radarr", "Rel")
	for _, c := range hostileNames {
		t.Run(c.label, func(t *testing.T) {
			got, err := Within(root, filepath.Join(root, c.name), false)
			if c.within {
				if err != nil {
					t.Errorf("Within refused %q: %v", c.name, err)
				} else if !strings.HasPrefix(got, root+string(filepath.Separator)) {
					t.Errorf("Within accepted %q as %q, not below %q", c.name, got, root)
				}
			} else if err == nil {
				t.Errorf("Within accepted %q as %q: it leaves %q or is the folder itself", c.name, got, root)
			}
			if IsPathElement(c.name) != c.element {
				t.Errorf("IsPathElement(%q) = %v, want %v", c.name, !c.element, c.element)
			}
			if e := PathElementName(c.name, "fb"); !IsPathElement(e) {
				t.Errorf("PathElementName(%q) = %q, not one path element", c.name, e)
			}
		})
	}
}

// The folder itself is accepted only when the caller allows it; anything
// above it never is, and a relative path against an absolute folder is
// refused rather than read as inside.
func TestWithinRootAndMixedPaths(t *testing.T) {
	root := filepath.Join(t.TempDir(), "downloads")
	for _, p := range []string{root, root + "/", root + "/.", root + "/a/.."} {
		if _, err := Within(root, p, false); err == nil {
			t.Errorf("Within(%q, %q, false) accepted the folder itself", root, p)
		}
		if got, err := Within(root, p, true); err != nil || got != root {
			t.Errorf("Within(%q, %q, true) = %q, %v; want %q", root, p, got, err, root)
		}
	}
	for _, p := range []string{filepath.Dir(root), root + "-other/x", "/", "relative/x"} {
		if got, err := Within(root, p, true); err == nil {
			t.Errorf("Within(%q, %q, true) accepted %q", root, p, got)
		}
	}
	if got, err := Within(root+"/", root+"/x/../y", false); err != nil || got != root+"/y" {
		t.Errorf("Within did not clean: %q, %v", got, err)
	}
}
