package server

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// The config read lists every event constant (bar repair_pending, which
// nothing sends), so the settings page cannot fall behind.
func TestConfigListsEveryNotificationEvent(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "../../internal/config/notification.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var declared []string
	ast.Inspect(f, func(n ast.Node) bool {
		spec, ok := n.(*ast.ValueSpec)
		if !ok {
			return true
		}
		if id, ok := spec.Type.(*ast.Ident); !ok || id.Name != "NotificationEvent" {
			return true
		}
		for _, v := range spec.Values {
			s, err := strconv.Unquote(v.(*ast.BasicLit).Value)
			if err != nil {
				t.Fatal(err)
			}
			if s != string(config.EventRepairPending) {
				declared = append(declared, s)
			}
		}
		return true
	})
	if len(declared) < 13 {
		t.Fatalf("test setup: found only %d event constants: %v", len(declared), declared)
	}

	previousPath := config.GetMainPath()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(func() {
		config.Reset()
		config.SetConfigPath(previousPath)
	})
	s := &Server{logger: zerolog.Nop(), manager: newTestManager(t)}
	rec := httptest.NewRecorder()
	s.handleGetConfig(rec, httptest.NewRequest(http.MethodGet, "/api/config", nil))
	var body struct {
		Events []config.NotificationEventInfo `json:"notification_events"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode (%d): %v", rec.Code, err)
	}
	var listed []string
	for _, e := range body.Events {
		listed = append(listed, string(e.Event))
		if e.Label == "" || e.Group == "" {
			t.Errorf("event %q has no label or group", e.Event)
		}
	}
	slices.Sort(declared)
	slices.Sort(listed)
	if !slices.Equal(declared, listed) {
		t.Errorf("events listed by the config read:\n %v\nwant:\n %v", listed, declared)
	}
}

// A settings save keeps every event the user did not untick, in the source
// script and in the built one the server embeds.
func TestSettingsSaveKeepsNotificationEvents(t *testing.T) {
	var all []string
	for _, e := range config.NotificationEventList {
		all = append(all, string(e.Event))
	}
	list, _ := json.Marshal(config.NotificationEventList)

	// The stub reads the rendered boxes back out of the container's markup.
	script := `
rattrEls['notificationEvents'] = {innerHTML: ''};
var boxes = [];
document.getElementById = function(id){ return rattrEls[id] || null; };
document.querySelectorAll = function(){ return boxes; };
document.querySelector = function(sel){
  var v = (sel.match(/value="([^"]*)"/) || [])[1];
  return boxes.filter(function(b){ return b.value === v; })[0] || null; };
function settingsSave(saved, untick) {
  var cm = Object.create(ConfigManager.prototype);
  boxes = [];
  if (cm.renderNotificationEvents) {
    var render = cm.renderNotificationEvents;
    cm.renderNotificationEvents = function(list){
      render.call(this, list);
      var re = /name="notifications\.events\[\]" value="([^"]*)"/g, m;
      while ((m = re.exec(rattrEls['notificationEvents'].innerHTML))) boxes.push({value: m[1], checked: false});
    };
  } else {
    ['download_complete','download_failed','repair_pending','repair_complete','repair_failed','repair_cancelled']
      .forEach(function(v){ boxes.push({value: v, checked: false}); });
  }
  cm.populateNotificationSettings({enabled: true, events: saved}, ` + string(list) + `);
  boxes.forEach(function(b){ if (untick.indexOf(b.value) >= 0) b.checked = false; });
  return {boxes: boxes.map(function(b){ return b.value; }), events: cm.collectNotificationsConfig().events};
}
JSON.stringify([
  settingsSave(['download_failed', 'backup_failed', 'links_dropped', 'some_unknown'], []),
  settingsSave(['download_failed', 'backup_failed'], ['download_failed']),
  settingsSave(['download_failed', 'repair_pending'], ['download_failed']),
  settingsSave(['download_failed', 'repair_pending'], []),
  settingsSave([], [])
])`

	for _, src := range []string{"assets/js/config.js", "assets/build/js/config.js"} {
		t.Run(strings.ReplaceAll(src, "/", "_"), func(t *testing.T) {
			out := rattrJS(t, []string{src}, script)
			var got []struct{ Boxes, Events []string }
			if err := json.Unmarshal([]byte(out), &got); err != nil {
				t.Fatalf("decode %q: %v", out, err)
			}
			boxes := slices.Clone(got[0].Boxes)
			slices.Sort(boxes)
			want := slices.Clone(all)
			slices.Sort(want)
			if !slices.Equal(boxes, want) {
				t.Errorf("checkboxes:\n %v\nwant one per event:\n %v", boxes, want)
			}
			for i, want := range [][]string{
				{"backup_failed", "download_failed", "links_dropped", "some_unknown"},
				{"backup_failed"},
				{},
				{"download_failed", "repair_pending"},
				{},
			} {
				events := slices.Clone(got[i].Events)
				slices.Sort(events)
				if !slices.Equal(events, want) {
					t.Errorf("case %d: saved events %v, want %v", i, events, want)
				}
			}
		})
	}
}
