package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// The batch delete answers 200 with what happened to each id, and a non-200
// only when every id failed with a real error.
func TestHandleBatchDeleteBrowseTorrents(t *testing.T) {
	m := newTestManager(t)
	s := &Server{manager: m, logger: zerolog.Nop()}
	for _, id := range []string{"browse-k1", "browse-k3"} {
		entry := &storage.Entry{
			InfoHash:  id,
			Name:      id,
			Protocol:  config.ProtocolNZB,
			Files:     map[string]*storage.File{},
			Providers: map[string]*storage.ProviderEntry{},
		}
		if err := m.Storage().AddOrUpdate(entry); err != nil {
			t.Fatal(err)
		}
	}
	del := func(body string) (int, map[string][]string) {
		w := httptest.NewRecorder()
		s.handleBatchDeleteBrowseTorrents(w, httptest.NewRequest(http.MethodDelete, "/api/browse/torrents/batch", strings.NewReader(body)))
		var got map[string][]string
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
			t.Fatalf("answer %d %q is not the result lists: %v", w.Code, w.Body.String(), err)
		}
		return w.Code, got
	}
	check := func(got map[string][]string, key string, want ...string) {
		t.Helper()
		if got[key] == nil || !slices.Equal(got[key], want) {
			t.Errorf("%s = %#v, want %v", key, got[key], want)
		}
	}

	code, got := del(`{"ids":["browse-k1","browse-gone","browse-k3"]}`)
	if code != http.StatusOK {
		t.Errorf("mixed list answered %d, want 200", code)
	}
	check(got, "deleted", "browse-k1", "browse-k3")
	check(got, "not_found", "browse-gone")
	check(got, "failed")

	code, got = del(`{"ids":["browse-gone"]}`)
	if code != http.StatusOK {
		t.Errorf("unknown-only list answered %d, want 200", code)
	}
	check(got, "not_found", "browse-gone")

	// A closed store fails every id with an error other than not found.
	if err := m.Storage().Close(); err != nil {
		t.Fatal(err)
	}
	code, got = del(`{"ids":["browse-k1","browse-k3"]}`)
	if code != http.StatusInternalServerError {
		t.Errorf("every id failing answered %d, want 500", code)
	}
	check(got, "failed", "browse-k1", "browse-k3")
}
