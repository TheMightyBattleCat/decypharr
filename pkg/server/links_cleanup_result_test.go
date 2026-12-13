package server

// The Links page's clean-up result: kept links are counted and listed with the
// reason. Same JavaScriptCore harness as repair_attr_escape_test.go.

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestLinksCleanupResultShowsKeptLinks(t *testing.T) {
	render := func(t *testing.T, res map[string]any) (text, list string) {
		raw, _ := json.Marshal(res)
		out := rattrJS(t, []string{"assets/js/links.js"}, `
var res = `+string(raw)+`;
var l = window.decypharrLinks;
var s = l.cleanupSummary(res);
if (s.kept.length) l.showCleanupResult(res, s);
JSON.stringify([s.text, document.getElementById('links-modal').innerHTML])`)
		var got []string
		if err := json.Unmarshal([]byte(out), &got); err != nil || len(got) != 2 {
			t.Fatalf("output %q: %v", out, err)
		}
		return got[0], got[1]
	}

	t.Run("every link kept", func(t *testing.T) {
		text, list := render(t, map[string]any{"removed": 0, "failed": 0, "live_again": 1, "errors": []string{
			"/lib/a.mkv: live again, link kept",
			"/lib/b.mkv: no longer target_gone, link kept",
			"/lib/<img src=x>.mkv: record cannot be decoded, link kept",
		}})
		if want := "Removed 0, failed 0, kept 3"; text != want {
			t.Errorf("toast = %q, want %q", text, want)
		}
		for _, want := range []string{"/lib/a.mkv: live again", "/lib/b.mkv: no longer target_gone", "&lt;img src=x&gt;"} {
			if !strings.Contains(list, want) {
				t.Errorf("result list lacks %q: %s", want, list)
			}
		}
		if strings.Contains(list, "<img") {
			t.Errorf("a path became markup: %s", list)
		}
	})

	t.Run("a failure is not counted as kept", func(t *testing.T) {
		text, list := render(t, map[string]any{"removed": 2, "failed": 1, "errors": []string{
			"/lib/a.mkv: live again, link kept",
			"/lib/c.mkv: permission denied",
		}})
		if want := "Removed 2, failed 1, kept 1"; text != want {
			t.Errorf("toast = %q, want %q", text, want)
		}
		if !strings.Contains(list, "permission denied") {
			t.Errorf("result list lacks the failure: %s", list)
		}
	})

	t.Run("nothing there", func(t *testing.T) {
		if text, list := render(t, map[string]any{"removed": 0, "failed": 0}); text != "Nothing to remove (already gone)" || list != "" {
			t.Errorf("toast = %q, list %q", text, list)
		}
	})
}
