package parser

import "testing"

// The release name becomes the folder inside the category folder and, for
// a single-file release, the file name. It must be one path element that
// is not "." or "..": "..nzb" was stored as ".", so the category folder was
// the release's folder and a delete removed it whole (T-125); "AC/DC.nzb"
// named a folder "AC" that no mount path or WebDAV route reaches (T-107).
func TestDetermineNZBNameIsOneFolderName(t *testing.T) {
	for _, c := range []struct {
		filename string
		meta     map[string]string
		want     string
	}{
		{"Plain.Movie.2020.1080p.nzb", nil, "Plain.Movie.2020.1080p"},
		{"AC/DC.Live.2011.1080p.nzb", nil, "AC-DC.Live.2011.1080p"},
		{"../../Esc.CD.2020.nzb", nil, "-..-Esc.CD.2020"},
		{`..\Esc.BS.nzb`, nil, "-Esc.BS"},
		{"Mission: Impossible.nzb", nil, "Mission Impossible"},
		{"..nzb", nil, ""},
		{".nzb", nil, ""},
		{"...nzb", nil, ""},
		{"..nzb", map[string]string{"Name": "From.Meta.Name"}, "From.Meta.Name"},
		{"", map[string]string{"Name": "..", "title": "From/Title"}, "From-Title"},
		{"", nil, ""},
	} {
		if got := determineNZBName(c.filename, c.meta); got != c.want {
			t.Errorf("determineNZBName(%q, %v) = %q, want %q", c.filename, c.meta, got, c.want)
		}
	}
}
