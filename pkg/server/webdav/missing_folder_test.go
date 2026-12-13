package webdav

import (
	"net/http"
	"testing"
)

// A release folder that does not exist is not found, whatever reads it: HEAD
// used to dereference the missing folder and panic, and PROPFIND listed it as
// an empty folder.
func TestMissingReleaseFolderIsNotFound(t *testing.T) {
	srv, _ := newInternalServer(t)

	// PROPFIND and GET first: HEAD's panic cut the connection and ended the test.
	for _, method := range []string{PROPFIND, http.MethodGet, http.MethodHead} {
		resp, _ := doReq(t, method, srv.URL+"/__all__/missing", func(r *http.Request) { r.Header.Set("Depth", "1") })
		if resp.StatusCode != http.StatusNotFound {
			t.Errorf("%s on a missing folder: status %d, want 404", method, resp.StatusCode)
		}
	}

	// A folder that is there still answers as before.
	for method, want := range map[string]int{http.MethodHead: http.StatusOK, PROPFIND: http.StatusMultiStatus} {
		resp, _ := doReq(t, method, srv.URL+"/__all__/"+splitSeason, func(r *http.Request) { r.Header.Set("Depth", "1") })
		if resp.StatusCode != want {
			t.Errorf("%s on an existing folder: status %d, want %d", method, resp.StatusCode, want)
		}
	}
}
