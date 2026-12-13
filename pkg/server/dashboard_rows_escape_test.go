package server

// The Downloads dashboard writes the info hash from GET /api/torrents into the
// checkbox's data-hash attribute and, cut to 8 characters, into the row text.
// Same JavaScriptCore harness as repair_attr_escape_test.go.

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestDashboardRowsEscapeInfoHash(t *testing.T) {
	for name, hash := range map[string]string{
		// Closes a double-quoted attribute and adds a handler.
		"attribute": `abc" autofocus onfocus="pwned=6" x="`,
		// Its first 8 characters open an img element in text.
		"short hash": `<img src=x onerror=pwned=7>`,
	} {
		t.Run(name, func(t *testing.T) {
			rows, _ := json.Marshal([]map[string]any{{"info_hash": hash, "name": "Movie", "state": "downloading", "size": 1}})
			out := rattrJS(t, []string{"assets/js/dashboard.js"}, `
var d = Object.create(TorrentDashboard.prototype);
d.state = {torrents: `+string(rows)+`, selectedEntries: new Set()};
d.refs = {torrentsList: document.getElementById('list')};
d.renderTorrents();
rattrCollect()`)
			if !strings.Contains(out, "torrent-select") {
				t.Fatalf("no row rendered: %q", out)
			}
			if live := liveMarkup(t, out); len(live) > 0 {
				t.Errorf("Downloads dashboard: the info hash became live markup: %v", live)
			}
		})
	}
}
