package utils

import (
	"net/http"
	"testing"
)

// Names become folder and file names: '/' and '\' are mapped to '-' and ':'
// is dropped, so a name is one path element (T-107). Before, '/' and ':'
// were kept and "AC/DC" named a folder "AC" that does not exist.
func TestRemoveInvalidCharsKeepsOnePathElement(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"AC/DC.Live.2011.1080p", "AC-DC.Live.2011.1080p"},
		{`a\b`, "a-b"},
		{"c:d", "cd"},
		{"Sample/inner-sample.mkv", "Sample-inner-sample.mkv"},
		{"../../Esc.CD.2020", "..-..-Esc.CD.2020"},
		{"x<>\"|?*\x01y", "xy"},
		{"Plain.Release.2020.1080p", "Plain.Release.2020.1080p"},
		{"Show.S01E01&#39;);pwned=1;(&#39;.mkv", "Show.S01E01&#39;);pwned=1;(&#39;.mkv"},
	} {
		if got := RemoveInvalidChars(c.in); got != c.want {
			t.Errorf("RemoveInvalidChars(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestPathElementNameNeverNamesTheParent(t *testing.T) {
	for _, c := range []struct{ in, want string }{
		{"", "fb"},
		{".", "fb"},
		{"..", "fb"},
		{" .. ", "fb"},
		{"../x", "-x"},
		{"../../Esc", "-..-Esc"},
		{".hidden", "hidden"},
		{"AC/DC", "AC-DC"},
		{"Movie.2020", "Movie.2020"},
	} {
		if got := PathElementName(c.in, "fb"); got != c.want {
			t.Errorf("PathElementName(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestIsPathElement(t *testing.T) {
	for _, c := range []struct {
		in   string
		want bool
	}{
		{"radarr", true},
		{"tv sonarr", true},
		{"radarr-imported", true},
		{"..x", true},
		{"", false},
		{".", false},
		{"..", false},
		{"../x", false},
		{"a/b", false},
		{`a\b`, false},
		{"/abs", false},
		{" radarr", false},
		{"radarr\n", false},
		{"ra\x00darr", false},
	} {
		if got := IsPathElement(c.in); got != c.want {
			t.Errorf("IsPathElement(%q) = %v, want %v", c.in, got, c.want)
		}
	}
}

// An indexer's Content-Disposition filename and the URL path are the
// server's choice: only their last element names the NZB (T-14). Before,
// "../../Esc.CD.2020.nzb" came back as is, and an escaped "%2F" in the URL
// path was unescaped after the base name was taken.
func TestGetFilenameFromResponseKeepsTheLastElement(t *testing.T) {
	for _, c := range []struct {
		label, cd, url, want string
	}{
		{"quoted ../", `attachment; filename="../../Esc.CD.2020.nzb"`, "http://ix/get/1", "Esc.CD.2020.nzb"},
		{"filename* with a folder", `attachment; filename*=UTF-8''..%2F..%2FEsc.Star.nzb`, "http://ix/get/1", "Esc.Star.nzb"},
		{"backslash", `attachment; filename="..\..\Esc.BS.nzb"`, "http://ix/get/1", "Esc.BS.nzb"},
		{"manual fallback", `attachment; filename=../[x]/Esc.Manual.nzb; size=1`, "http://ix/get/1", "Esc.Manual.nzb"},
		{"dot dot only, falls to the URL", `attachment; filename=".."`, "http://ix/get/From.URL.nzb", "From.URL.nzb"},
		{"URL %252F", "", "http://ix/get/..%252F..%252FEsc.URL.2020.nzb", "Esc.URL.2020.nzb"},
		{"URL %2F", "", "http://ix/get/..%2F..%2FEsc.URL2.nzb", "Esc.URL2.nzb"},
		{"URL plus", "", "http://ix/get/Show+Name.nzb", "Show Name.nzb"},
		{"URL ending in ..", "", "http://ix/get/..", "downloaded_file"},
		{"plain", `attachment; filename="Plain.Movie.2020.nzb"`, "http://ix/get/1", "Plain.Movie.2020.nzb"},
	} {
		resp := &http.Response{Header: http.Header{}}
		if c.cd != "" {
			resp.Header.Set("Content-Disposition", c.cd)
		}
		if got := getFilenameFromResponse(resp, c.url); got != c.want {
			t.Errorf("%s: getFilenameFromResponse = %q, want %q", c.label, got, c.want)
		}
	}
}
