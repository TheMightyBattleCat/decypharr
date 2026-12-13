package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// The preview refuses a name the save would refuse as built in or a
// provider's: before, it answered 200 with matches for such a folder.
func TestHandlePreviewVirtualFolder_RefusesReservedNames(t *testing.T) {
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}
	restoreConfigAfter(t)
	if _, err := config.Update(func(c *config.Config) error {
		c.Debrids = []config.Debrid{{Name: "realdebrid"}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	preview := func(name string) (int, string) {
		w := httptest.NewRecorder()
		body := settingsBody(t, "folder", map[string]any{"name": name})
		s.handlePreviewVirtualFolder(w, httptest.NewRequest(http.MethodPost, "/api/virtual-folders/preview", strings.NewReader(body)))
		return w.Code, w.Body.String()
	}

	for _, name := range []string{"__ALL__", "NZBs", "RealDebrid"} {
		code, body := preview(name)
		if code != http.StatusBadRequest || !strings.Contains(body, "conflicts with the built-in or provider folder") {
			t.Errorf("preview of %q = %d %q, want 400 naming the conflict", name, code, body)
		}
	}
	if code, body := preview("Movies"); code != http.StatusOK {
		t.Errorf("preview of %q = %d %q, want 200", "Movies", code, body)
	}
}
