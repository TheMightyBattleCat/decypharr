package server

import (
	"encoding/json"
	"strings"
	"testing"

	"golang.org/x/net/html"
	"golang.org/x/net/html/atom"
)

// The Browse path holds names as they are, not URL-encoded: a "%" in a release
// name must neither stop the breadcrumbs from rendering nor be decoded away.
func TestBrowseBreadcrumbsShowNamesWithPercentAsTheyAre(t *testing.T) {
	names := []string{"Show 100% Real", "A%2FB", "Half %zz", "Ends in %"}
	namesJSON, _ := json.Marshal(names)

	out := runBrowseJS(t, `
var window = {urlBase: '/'};
JSON.stringify(`+string(namesJSON)+`.map(function (name) {
  var fb = Object.create(FileBrowser.prototype);
  var nav = {innerHTML: '', querySelectorAll: function () { return []; }};
  var button = {classList: {toggle: function () {}}};
  fb.state = {currentPath: '/__all__/' + name};
  fb.refs = {breadcrumbNav: nav, staleNZBsBtn: button};
  try { fb.updateBreadcrumbs(); } catch (e) { return {error: String(e)}; }
  return {html: nav.innerHTML};
}))`)
	var results []struct {
		HTML  string `json:"html"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal([]byte(out), &results); err != nil {
		t.Fatalf("decode %q: %v", out, err)
	}
	if len(results) != len(names) {
		t.Fatalf("got %d results for %d names", len(results), len(names))
	}

	for i, name := range names {
		if results[i].Error != "" {
			t.Errorf("%q: breadcrumbs threw: %s", name, results[i].Error)
			continue
		}
		ctx := &html.Node{Type: html.ElementNode, Data: "ul", DataAtom: atom.Ul}
		nodes, err := html.ParseFragment(strings.NewReader(results[i].HTML), ctx)
		if err != nil {
			t.Fatalf("%q: parse: %v", name, err)
		}
		var text, dataPath string
		var walk func(*html.Node)
		walk = func(n *html.Node) {
			if n.Type == html.ElementNode && n.Data == "a" {
				text, dataPath = "", ""
				for _, a := range n.Attr {
					if a.Key == "data-path" {
						dataPath = a.Val
					}
				}
				if n.FirstChild != nil && n.FirstChild.Type == html.TextNode {
					text = strings.TrimSpace(n.FirstChild.Data)
				}
			}
			for c := n.FirstChild; c != nil; c = c.NextSibling {
				walk(c)
			}
		}
		for _, n := range nodes {
			walk(n)
		}
		// The walk leaves the values of the last link: the folder itself.
		if text != name {
			t.Errorf("%q: last breadcrumb reads %q", name, text)
		}
		if want := "/__all__/" + name; dataPath != want {
			t.Errorf("%q: last breadcrumb opens %q, want %q", name, dataPath, want)
		}
	}
}
