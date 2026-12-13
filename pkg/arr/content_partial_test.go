package arr

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// partialSonarr answers a two-series library; fault picks how series 2's
// episodefile (or episode) call fails.
func partialSonarr(t *testing.T, path, fault string) *Arr {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	js := func(w http.ResponseWriter, v any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sid, _ := strconv.Atoi(r.URL.Query().Get("seriesId"))
		p := strings.TrimSuffix(r.URL.Path, "/")
		if sid == 2 && p == path {
			switch fault {
			case "403":
				http.Error(w, `{"message":"Forbidden"}`, http.StatusForbidden)
				return
			case "html":
				w.Header().Set("Content-Type", "text/html")
				_, _ = w.Write([]byte(`<html><body>Sign in</body></html>`))
				return
			case "short":
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`[{"id":2001,"seriesId":2,"path":`))
				return
			}
		}
		switch p {
		case "/api/v3/series":
			js(w, []map[string]any{{"id": 1, "title": "Show One"}, {"id": 2, "title": "Show Two"}})
		case "/api/v3/episodefile":
			js(w, []map[string]any{{"id": 1000 + sid, "seriesId": sid, "seasonNumber": 1, "path": "/tv/show" + strconv.Itoa(sid) + "/e1.mkv", "size": 10}})
		case "/api/v3/episode":
			js(w, []map[string]any{{"id": 9000 + sid, "episodeFileId": 1000 + sid, "seasonNumber": 1, "episodeNumber": 1}})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return New("sonarr", srv.URL, "k", false, nil, "", "manual")
}

func TestGetMediaFailsWhenOneSeriesCannotBeRead(t *testing.T) {
	ctx := context.Background()

	got, err := partialSonarr(t, "", "").GetMedia(ctx, "")
	if err != nil || len(got) != 2 {
		t.Fatalf("control: %d series, err %v; want 2 and no error", len(got), err)
	}

	for _, path := range []string{"/api/v3/episodefile", "/api/v3/episode"} {
		for _, fault := range []string{"403", "html", "short"} {
			got, err := partialSonarr(t, path, fault).GetMedia(ctx, "")
			if err == nil {
				t.Errorf("%s answering %s: no error, %d series listed; want an error, never a partial library", path, fault, len(got))
				continue
			}
			if got != nil {
				t.Errorf("%s answering %s: %d series returned with the error; want none", path, fault, len(got))
			}
			if !strings.Contains(err.Error(), `"Show Two"`) {
				t.Errorf("%s answering %s: error %q does not name series 2", path, fault, err)
			}
		}
	}
}

func TestGetMoviesRefusedIsAnError(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	for _, st := range []int{http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, `{"message":"refused"}`, st)
		}))
		a := New("radarr", srv.URL, "k", false, nil, "", "manual")
		got, err := a.GetMovies(context.Background(), "")
		srv.Close()
		if err == nil {
			t.Errorf("movie list answered %d: no error, %d movies; want an error, never an empty library", st, len(got))
		} else if !strings.Contains(err.Error(), strconv.Itoa(st)) {
			t.Errorf("movie list answered %d: error %q does not give the status", st, err)
		}
	}
}
