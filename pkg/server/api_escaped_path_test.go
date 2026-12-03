package server

import (
	"net/http"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// The browse and entry-health routes take entry names as path parameters,
// escaped once by the page (encodeURIComponent). A name holding a valid
// escape ("Z%41", requested as "Z%2541") reaches that entry, not "ZA".
func TestAPIPathNamesDecodedOnce(t *testing.T) {
	router, cookie, s := tokenScopeServer(t)
	for _, e := range []struct{ hash, name string }{{"api-pct", "Z%41"}, {"api-plain", "ZA"}} {
		if err := s.manager.AddOrUpdate(&storage.Entry{
			InfoHash: e.hash, Name: e.name, Protocol: config.ProtocolNZB, IsComplete: true,
			Files: map[string]*storage.File{e.name + ".mkv": {Name: e.name + ".mkv", Size: 10, InfoHash: e.hash}},
		}, nil); err != nil {
			t.Fatal(err)
		}
		if err := s.manager.Storage().SaveEntryHealth(&storage.EntryHealth{EntryName: e.name, Status: storage.HealthStatus("st-" + e.hash)}); err != nil {
			t.Fatal(err)
		}
	}

	cases := []struct{ path, want, notWant string }{
		{"/api/repair/health/Z%2541", "st-api-pct", "st-api-plain"},
		{"/api/browse/__all__/Z%2541", "Z%41.mkv", "ZA.mkv"},
		// Escaped more than Go would ("%41" as "%25%34%31"): net/http keeps
		// the raw path, which chi already routes on; still decoded once.
		{"/api/repair/health/Z%25%34%31", "st-api-pct", "st-api-plain"},
	}
	for _, c := range cases {
		rec := callWithSession(router, cookie, http.MethodGet, c.path, "")
		body := rec.Body.String()
		if rec.Code != http.StatusOK || !strings.Contains(body, c.want) || strings.Contains(body, c.notWant) {
			t.Errorf("GET %s → %d %q, want 200 naming %q and not %q", c.path, rec.Code, body, c.want, c.notWant)
		}
	}
}
