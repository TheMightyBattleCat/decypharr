package server

// The Repair page writes server text into attribute values. Each test loads
// assets/js/repair.js into JavaScriptCore (osascript) with a stub DOM whose
// textContent -> innerHTML escaping follows a browser's text-node
// serialisation (&, <, > and U+00A0 escaped, quotes not), then checks the
// produced markup for live img/script elements and on* attributes.

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// rattrDOM is a stub DOM: every element records innerHTML; createElement'd
// rows appended anywhere are collected in rattrOut.
const rattrDOM = `
var rattrOut = [];
function rattrEl(tag) {
  var el = {tag: tag || 'div', _text: '', innerHTML: '', className: '', style: {}, dataset: {}, children: [], hidden: false,
    value: '', checked: false, disabled: false, title: '',
    classList: {add: function(){}, remove: function(){}, toggle: function(){}, contains: function(){ return false; }},
    setAttribute: function(){}, getAttribute: function(){ return null; }, removeAttribute: function(){},
    addEventListener: function(){}, removeEventListener: function(){},
    querySelector: function(){ return null; }, querySelectorAll: function(){ return []; },
    appendChild: function(c){ this.children.push(c); rattrOut.push(c); return c; },
    insertAdjacentHTML: function(p, h){ rattrOut.push({innerHTML: h}); },
    remove: function(){}, closest: function(){ return null; }, focus: function(){}, replaceChildren: function(){}};
  Object.defineProperty(el, 'textContent', {
    set: function(v) { this._text = String(v); this.innerHTML = String(v).replace(/&/g,'&amp;').replace(/ /g,'&nbsp;').replace(/</g,'&lt;').replace(/>/g,'&gt;'); },
    get: function() { return this._text; }});
  return el;
}
var rattrEls = {};
var document = {createElement: rattrEl, getElementById: function(id){ if (!rattrEls[id]) rattrEls[id] = rattrEl('div'); return rattrEls[id]; },
  querySelector: function(){ return null; }, querySelectorAll: function(){ return []; }, addEventListener: function(){}, body: rattrEl('body')};
var window = {urlBase: '/', addEventListener: function(){}, location: {href: '', search: '', pathname: '/'},
  decypharrUtils: {formatBytes: function(n){ return String(n); }, createToast: function(){},
    escapeHtml: function(text){ var map = {'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#039;'}; return text ? String(text).replace(/[&<>"']/g, function(m){ return map[m]; }) : ''; }}};
var localStorage = {getItem: function(){ return null; }, setItem: function(){}};
var setTimeout = function(){ return 0; }, clearTimeout = function(){}, setInterval = function(){ return 0; }, clearInterval = function(){};
var console = {log: function(){}, error: function(){}, warn: function(){}};
function rattrCollect() {
  var out = [];
  for (var id in rattrEls) { if (rattrEls[id].innerHTML) out.push(rattrEls[id].innerHTML); }
  rattrOut.forEach(function(c){ if (c.innerHTML) out.push('<table><tbody>' + c.innerHTML + '</tbody></table>'); });
  return out.join('\n');
}
`

// rattrJS runs the page scripts (in order) after the stub DOM, then script, and
// returns the last value.
func rattrJS(t *testing.T, sources []string, script string) string {
	t.Helper()
	if _, err := exec.LookPath("osascript"); err != nil {
		t.Skip("needs osascript (JavaScriptCore)")
	}
	var b strings.Builder
	b.WriteString(rattrDOM)
	for _, src := range sources {
		data, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		b.Write(data)
		b.WriteString("\n;\n")
	}
	b.WriteString(script)
	f := filepath.Join(t.TempDir(), "rattr.js")
	if err := os.WriteFile(f, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("osascript", "-l", "JavaScript", f).CombinedOutput()
	if err != nil {
		t.Fatalf("osascript: %v: %s", err, out)
	}
	return strings.TrimSpace(string(out))
}

// A name a debrid torrent can carry (torrent names are not cleaned): it
// closes a double-quoted attribute and adds a handler.
const rattrQuoteName = `Movie" autofocus onfocus="pwned=1" x="`

// A name with markup, for text contexts.
const rattrMarkupName = `<img src=x onerror=pwned=2>`

// The Repair page's broken-entries rows: aria-label="Recheck ${this.escape(name)}".
func TestRepairBrokenRowsAttributeEscape(t *testing.T) {
	entries, _ := json.Marshal([]map[string]any{
		{"entry_name": rattrQuoteName, "protocol": "torrent", "file_count": 1, "broken_count": 1, "failure_reason": rattrMarkupName,
			"broken_files": []map[string]any{{"file_name": rattrMarkupName, "reason": rattrQuoteName, "arr_name": rattrMarkupName}}},
	})
	out := rattrJS(t, []string{"assets/js/repair.js"}, `
var rm = Object.create(RepairManager.prototype);
rm.brokenState = {items: [], page: 1, pageSize: 50};
rm.updateBrokenCount = function(){};
rm.renderBrokenPagination = function(){};
rm.renderBroken(`+string(entries)+`);
rattrCollect()`)
	if live := liveMarkup(t, out); len(live) > 0 {
		t.Errorf("broken-entries row: a torrent name became live markup: %v", live)
		i := strings.Index(out, "aria-label")
		t.Logf("rendered: %s", out[i:min(len(out), i+160)])
	}
}

// The Plex reaper candidates table: data-rating-key="${this.escape(key)}".
func TestRepairPlexReapAttributeEscape(t *testing.T) {
	payload, _ := json.Marshal(map[string]any{
		"candidates": []map[string]any{{"rating_key": `1" autofocus onfocus="pwned=3" x="`, "status": "reapable", "title": rattrMarkupName,
			"section_title": rattrMarkupName, "reason": rattrMarkupName, "detail": rattrMarkupName,
			"stale": []map[string]any{{"files": []string{"/media/" + rattrMarkupName}}}}},
	})
	out := rattrJS(t, []string{"assets/js/repair.js"}, `
var rm = Object.create(RepairManager.prototype);
var scan = `+string(payload)+`;
rm.plexReap = {filter: 'all', selected: new Set(), status: {mode: 'on', scan: scan}};
try { rm.renderPlexReap(); } catch (e) { rattrOut.push({innerHTML: '<p>render error: ' + e + '</p>'}); }
rattrCollect()`)
	if strings.Contains(out, "render error") {
		t.Logf("renderPlexReap: %s", out[strings.Index(out, "render error"):min(len(out), strings.Index(out, "render error")+200)])
	}
	if live := liveMarkup(t, out); len(live) > 0 {
		t.Errorf("Plex reap candidates: a rating key became live markup: %v", live)
	}
}
