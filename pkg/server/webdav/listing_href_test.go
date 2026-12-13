package webdav

import (
	"encoding/xml"
	"net/url"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/pkg/manager"
)

// Each child href in a listing must name that child: the parent's path plus
// the child's name as one path element. A name the path cleaner would fold
// ("..", ".", "a/../b", "a//b") or one holding a '/' (a yEnc file name like
// "Sample/x.mkv") must come back unchanged when the client decodes the last
// element, not point at the parent, a sibling or a subfolder.
func TestListingHrefNamesEachChildAsOneElement(t *testing.T) {
	names := []string{"..", ".", "a/../b", "a//b", "Sample/x.mkv", "x/", "100% #1? a b.mkv", "plain.mkv"}
	for _, parent := range []string{"/__all__/Rel", "/"} {
		children := make([]manager.FileInfo, 0, len(names))
		for _, nm := range names {
			children = append(children, *manager.NewFileInfoForTest(parent, nm, 5))
		}
		sb := convertToXML(parent, nil, children)
		var ans propfindAnswer
		if err := xml.Unmarshal(sb.Bytes(), &ans); err != nil {
			t.Fatalf("parent %q: listing is not valid XML: %v", parent, err)
		}
		if len(ans.Responses) != len(names) {
			t.Fatalf("parent %q: %d responses, want %d", parent, len(ans.Responses), len(names))
		}
		prefix := strings.TrimSuffix(parent, "/") + "/"
		for i, nm := range names {
			href := ans.Responses[i].Href
			rest, ok := strings.CutPrefix(href, prefix)
			if !ok {
				t.Errorf("parent %q, name %q: href %q is not under %q", parent, nm, href, prefix)
				continue
			}
			if strings.Contains(rest, "/") {
				t.Errorf("parent %q, name %q: href %q splits the name into more than one element", parent, nm, href)
				continue
			}
			got, err := url.PathUnescape(rest)
			if err != nil || got != nm {
				t.Errorf("parent %q, name %q: href %q decodes to %q (err %v)", parent, nm, href, got, err)
			}
			// A client resolving the href against the listing URL must
			// land on the same element, not fold a dot-segment.
			base, _ := url.Parse("http://h" + prefix)
			ref, _ := url.Parse(href)
			if res := base.ResolveReference(ref).EscapedPath(); res != href {
				t.Errorf("parent %q, name %q: href %q resolves to %q", parent, nm, href, res)
			}
		}
	}
}
