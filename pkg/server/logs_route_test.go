package server

import (
	"net/http"
	"strings"
	"testing"
)

// The deprecated /logs route is gone; /debug/logs is the one log route.
func TestLogsRouteIsOnlyUnderDebug(t *testing.T) {
	installWithoutLogin(t, "/")
	s := New(newTestManager(t))

	old := serveWithHeaders(s.router, http.MethodGet, "/logs", "", nil)
	if old.Code != http.StatusNotFound || strings.Contains(old.Body.String(), "No log file yet") || strings.Contains(old.Header().Get("Content-Disposition"), "application.log") {
		t.Errorf("/logs: status %d %q, want a plain 404 (the route is removed)", old.Code, strings.TrimSpace(old.Body.String()))
	}

	cur := serveWithHeaders(s.router, http.MethodGet, "/debug/logs", "", nil)
	served := cur.Code == http.StatusOK ||
		(cur.Code == http.StatusNotFound && strings.Contains(cur.Body.String(), "No log file yet"))
	if !served {
		t.Errorf("/debug/logs: status %d %q, want the log (200) or \"No log file yet\" (404)", cur.Code, strings.TrimSpace(cur.Body.String()))
	}
}
