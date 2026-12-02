package realdebrid

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// torrentListServer serves /torrents the way Real-Debrid does: offset and
// limit paging, X-Total-Count on every page with items, 204 past the end.
// pageCap caps the page size below the requested limit; fault, when it
// returns true, answers the page at that offset instead.
func torrentListServer(t *testing.T, statuses []string, pageCap int, fault func(w http.ResponseWriter, offset int) bool) *httptest.Server {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/torrents" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
			return
		}
		offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if fault != nil && fault(w, offset) {
			return
		}
		if pageCap > 0 && (limit <= 0 || limit > pageCap) {
			limit = pageCap
		}
		end := min(offset+limit, len(statuses))
		if offset >= end {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		page := make([]TorrentsResponse, 0, end-offset)
		for i := offset; i < end; i++ {
			page = append(page, TorrentsResponse{Id: fmt.Sprintf("id-%d", i), Filename: fmt.Sprintf("Release.%d", i), Hash: fmt.Sprintf("hash-%d", i), Status: statuses[i], Progress: 100})
		}
		w.Header().Set("X-Total-Count", strconv.Itoa(len(statuses)))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(page)
	}))
	t.Cleanup(server.Close)
	return server
}

func repeatStatus(status string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = status
	}
	return out
}

// A torrent list is whole only when every page was read and the items
// counted by what the pages held reach X-Total-Count. A list cut short
// returns what was read with types.ErrTorrentListIncomplete, so the
// refresh never takes the rest as gone from the provider.
func TestGetTorrentsReportsAnIncompleteList(t *testing.T) {
	downloaded := repeatStatus("downloaded", 6)
	mixed := append(append(repeatStatus("downloaded", 3), repeatStatus("downloading", 3)...), repeatStatus("downloaded", 3)...)
	noContentAt := func(at int) func(http.ResponseWriter, int) bool {
		return func(w http.ResponseWriter, offset int) bool {
			if offset != at {
				return false
			}
			w.WriteHeader(http.StatusNoContent)
			return true
		}
	}
	emptyArrayAt := func(at int) func(http.ResponseWriter, int) bool {
		return func(w http.ResponseWriter, offset int) bool {
			if offset != at {
				return false
			}
			w.Header().Set("X-Total-Count", "6")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte("[]"))
			return true
		}
	}
	// A later page that reports a lower total must not shorten the list.
	emptyArrayTotalZeroAt := func(at int) func(http.ResponseWriter, int) bool {
		return func(w http.ResponseWriter, offset int) bool {
			if offset != at {
				return false
			}
			w.Header().Set("X-Total-Count", "0")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte("[]"))
			return true
		}
	}
	lowerTotalThenNoContent := func(w http.ResponseWriter, offset int) bool {
		switch offset {
		case 3:
			w.Header().Set("X-Total-Count", "4")
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode([]TorrentsResponse{{Id: "id-3", Filename: "Release.3", Hash: "hash-3", Status: "downloaded", Progress: 100}})
			return true
		case 4:
			w.WriteHeader(http.StatusNoContent)
			return true
		}
		return false
	}
	cases := []struct {
		name     string
		statuses []string
		limit    int
		pageCap  int
		fault    func(http.ResponseWriter, int) bool
		want     int
		wantErr  error // nil, ErrTorrentListIncomplete or ErrTorrentListLimited
	}{
		{"every page read", downloaded, 0, 3, nil, 6, nil},
		{"empty account", nil, 0, 3, nil, 0, nil},
		{"204 before the total", downloaded, 0, 3, noContentAt(3), 3, types.ErrTorrentListIncomplete},
		{"[] before the total", downloaded, 0, 3, emptyArrayAt(3), 3, types.ErrTorrentListIncomplete},
		{"[] reporting total 0 before the total", downloaded, 0, 3, emptyArrayTotalZeroAt(3), 3, types.ErrTorrentListIncomplete},
		{"a page lowering the total, then 204", downloaded, 0, 3, lowerTotalThenNoContent, 4, types.ErrTorrentListIncomplete},
		{"a page of downloading torrents between downloaded ones", mixed, 0, 3, nil, 6, nil},
		{"limit below the provider's count", downloaded, 4, 0, nil, 4, types.ErrTorrentListLimited},
		{"limit above the provider's count", downloaded, 10, 0, nil, 6, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			server := torrentListServer(t, c.statuses, c.pageCap, c.fault)
			provider := &RealDebrid{Host: server.URL, client: request.New(request.WithMaxRetries(0)), config: config.Debrid{Name: "realdebrid", Limit: c.limit}, logger: zerolog.Nop()}
			got, err := provider.GetTorrents()
			if len(got) != c.want {
				t.Errorf("got %d torrents, want %d (err %v)", len(got), c.want, err)
			}
			for _, tr := range got {
				if tr.Status != types.TorrentStatusDownloaded {
					t.Errorf("listed a torrent that is not downloaded: %#v", tr)
				}
			}
			switch {
			case c.wantErr == nil && err != nil:
				t.Errorf("err = %v, want none: the list is complete", err)
			case c.wantErr != nil && !errors.Is(err, c.wantErr):
				t.Errorf("err = %v, want %v", err, c.wantErr)
			case c.wantErr == types.ErrTorrentListIncomplete && errors.Is(err, types.ErrTorrentListLimited):
				t.Errorf("err = %v: a short list must not read as the expected limit", err)
			}
		})
	}
}

// A failed page is still an error with no list, as before.
func TestGetTorrentsFailedPageReturnsNoList(t *testing.T) {
	server := torrentListServer(t, repeatStatus("downloaded", 6), 3, func(w http.ResponseWriter, offset int) bool {
		if offset != 3 {
			return false
		}
		http.Error(w, "boom", http.StatusInternalServerError)
		return true
	})
	provider := &RealDebrid{Host: server.URL, client: request.New(request.WithMaxRetries(0)), config: config.Debrid{Name: "realdebrid"}, logger: zerolog.Nop()}
	got, err := provider.GetTorrents()
	if err == nil || errors.Is(err, types.ErrTorrentListIncomplete) || got != nil {
		t.Fatalf("got %d torrents, err %v; want no list and a plain error", len(got), err)
	}
}
