package webdav

import "testing"

// WebDAV and the /stream route share resolveRange. It returns offsets inside
// the file, whether or not the file is a slice of its backing download:
// Manager.Stream moves them by the slice's start.
func TestResolveRange(t *testing.T) {
	tests := []struct {
		name       string
		header     string
		size       int64
		start, end int64
		kind       rangeKind
	}{
		{"no header", "", 500, 0, -1, rangeNone},
		{"range", "bytes=100-199", 500, 100, 199, rangeOne},
		{"open-ended range", "bytes=900-", 1000, 900, 999, rangeOne},
		{"suffix range", "bytes=-50", 1000, 950, 999, rangeOne},
		{"suffix longer than the file", "bytes=-5000", 1000, 0, 999, rangeOne},
		{"end past the file", "bytes=990-2000", 1000, 990, 999, rangeOne},
		{"unit in capitals", "Bytes=10-20", 500, 10, 20, rangeOne},
		{"spaces round the unit", "bytes = 3-4", 500, 3, 4, rangeOne},

		{"start at the end", "bytes=500-", 500, 0, 0, rangeUnsatisfiable},
		{"start past the end", "bytes=200003-", 200000, 0, 0, rangeUnsatisfiable},
		{"closed range past the end", "bytes=500-510", 500, 0, 0, rangeUnsatisfiable},
		{"zero-length suffix", "bytes=-0", 500, 0, 0, rangeUnsatisfiable},

		{"more than one range", "bytes=0-1,4-5", 500, 0, -1, rangeIgnored},
		{"two ranges, one past the end", "bytes=0-1,9999-", 500, 0, -1, rangeIgnored},
		{"reversed range", "bytes=5-2", 500, 0, -1, rangeIgnored},
		{"not a byte range", "items=0-1", 500, 0, -1, rangeIgnored},
		{"no spec", "bytes=", 500, 0, -1, rangeIgnored},
		{"bare dash", "bytes=-", 500, 0, -1, rangeIgnored},
		{"signed suffix", "bytes=--1", 500, 0, -1, rangeIgnored},
		{"plus sign", "bytes=+5-10", 500, 0, -1, rangeIgnored},
		{"garbage", "bytes=abc", 500, 0, -1, rangeIgnored},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			start, end, kind := resolveRange(tt.header, tt.size)
			if start != tt.start || end != tt.end || kind != tt.kind {
				t.Fatalf("resolveRange(%q) = %d-%d kind %d, want %d-%d kind %d",
					tt.header, start, end, kind, tt.start, tt.end, tt.kind)
			}
		})
	}
}
