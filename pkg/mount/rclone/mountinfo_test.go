package rclone

import "testing"

func TestUnescapeMountinfo(t *testing.T) {
	for in, want := range map[string]string{
		"/mnt/decypharr":           "/mnt/decypharr",
		`/mnt/my\040mount`:         "/mnt/my mount",
		`/mnt/tab\011and\134slash`: "/mnt/tab\tand\\slash",
		`/mnt/trailing\04`:         `/mnt/trailing\04`,
	} {
		if got := unescapeMountinfo(in); got != want {
			t.Errorf("unescapeMountinfo(%q) = %q, want %q", in, got, want)
		}
	}
}
