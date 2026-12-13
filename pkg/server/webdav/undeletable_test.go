package webdav

import (
	"net/http"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// The root, the groups and version.txt cannot be deleted, copied or moved:
// that is a refusal, not a server failure.
func TestUndeletableTargetIsRefused(t *testing.T) {
	srv, _ := newInternalServer(t)
	// With the login off, writes reach the handler without credentials.
	if _, err := config.Update(func(c *config.Config) error {
		c.UseAuth = false
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	for _, target := range []string{"/", "/__all__", "/__bad__", "/version.txt"} {
		for method, want := range map[string]int{
			http.MethodDelete: http.StatusForbidden,
			"COPY":            http.StatusMethodNotAllowed,
			"MOVE":            http.StatusMethodNotAllowed,
		} {
			resp, _ := doReq(t, method, srv.URL+target, func(r *http.Request) {
				r.Header.Set("Destination", srv.URL+"/elsewhere")
			})
			if resp.StatusCode != want {
				t.Errorf("%s %s: status %d, want %d", method, target, resp.StatusCode, want)
			}
			if want == http.StatusMethodNotAllowed {
				if got := resp.Header.Get("Allow"); got != "OPTIONS, GET, HEAD, PROPFIND" {
					t.Errorf("%s %s: Allow %q", method, target, got)
				}
			}
		}
	}

	// A file in a release still can be deleted.
	file := srv.URL + "/__all__/" + splitSeason + "/" + splitFile
	if resp, _ := doReq(t, http.MethodHead, file, nil); resp.StatusCode != http.StatusOK {
		t.Fatalf("HEAD on the file afterwards: status %d, want 200", resp.StatusCode)
	}
	if resp, _ := doReq(t, http.MethodDelete, file, nil); resp.StatusCode != http.StatusNoContent {
		t.Errorf("DELETE on a file: status %d, want 204", resp.StatusCode)
	}
}

// Copying is not supported: COPY and MOVE of a file that can be deleted are
// refused too, and the file stays where it was.
func TestCopyAndMoveAreRefused(t *testing.T) {
	srv, _ := newInternalServer(t)
	if _, err := config.Update(func(c *config.Config) error {
		c.UseAuth = false
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	file := srv.URL + "/__all__/" + splitSeason + "/" + splitFile
	for _, method := range []string{"COPY", "MOVE"} {
		resp, _ := doReq(t, method, file, func(r *http.Request) {
			r.Header.Set("Destination", srv.URL+"/elsewhere")
		})
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s: status %d, want 405", method, resp.StatusCode)
		}
		if got := resp.Header.Get("Allow"); got != "OPTIONS, GET, HEAD, PROPFIND" {
			t.Errorf("%s: Allow %q", method, got)
		}
	}
	if resp, _ := doReq(t, http.MethodHead, file, nil); resp.StatusCode != http.StatusOK {
		t.Errorf("HEAD on the file afterwards: status %d, want 200", resp.StatusCode)
	}
}
