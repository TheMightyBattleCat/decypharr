//go:build linux || (darwin && amd64)

package hanwen

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// isMountPoint reports whether path is listed as a mount point in the mount
// table file (/proc/self/mountinfo). known is false where that file cannot be
// read (not Linux).
func isMountPoint(mountinfo, path string) (mounted, known bool) {
	b, err := os.ReadFile(mountinfo)
	if err != nil {
		return false, false
	}
	want, err := filepath.Abs(path)
	if err != nil {
		want = filepath.Clean(path)
	}
	// The table holds resolved paths. Resolve the parent only: looking at a
	// mount point that is still there but dead fails.
	resolved := want
	if dir, err := filepath.EvalSymlinks(filepath.Dir(want)); err == nil {
		resolved = filepath.Join(dir, filepath.Base(want))
	}
	for line := range strings.SplitSeq(string(b), "\n") {
		f := strings.Fields(line)
		if len(f) < 5 {
			continue
		}
		if at := filepath.Clean(unescapeMountinfo(f[4])); at == want || at == resolved {
			return true, true
		}
	}
	return false, true
}

// unescapeMountinfo undoes the octal escapes (\040 for a space and so on)
// the kernel writes in mountinfo paths.
func unescapeMountinfo(s string) string {
	if !strings.Contains(s, "\\") {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			if v, err := strconv.ParseUint(s[i+1:i+4], 8, 8); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}
