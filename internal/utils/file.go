package utils

import (
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
)

// Within checks that path p lies inside the folder root and returns p
// cleaned. It works on the names alone: both are cleaned, and p is inside
// when the path from root to p does not climb out with "..". A name that
// only starts with two dots, such as "..foo", is inside. root itself
// counts only when allowRoot is set; a delete passes false, so it never
// takes the whole folder. A relative path against an absolute root is
// refused. Symlinks are not followed.
func Within(root, p string, allowRoot bool) (string, error) {
	root, p = filepath.Clean(root), filepath.Clean(p)
	rel, err := filepath.Rel(root, p)
	if err != nil {
		return "", fmt.Errorf("path %q is not inside %q: %w", p, root, err)
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("path %q is not inside %q", p, root)
	}
	if rel == "." && !allowRoot {
		return "", fmt.Errorf("path %q is the folder %q itself", p, root)
	}
	return p, nil
}

func PathUnescape(path string) string {
	// try to use url.PathUnescape
	if unescaped, err := url.PathUnescape(path); err == nil {
		return unescaped
	}

	// unescape %
	unescapedPath := strings.ReplaceAll(path, "%25", "%")

	// add others

	return unescapedPath
}

func FormatSize(bytes int64) string {
	const (
		KB = 1024
		MB = 1024 * KB
		GB = 1024 * MB
		TB = 1024 * GB
	)

	var size float64
	var unit string

	switch {
	case bytes >= TB:
		size = float64(bytes) / TB
		unit = "TB"
	case bytes >= GB:
		size = float64(bytes) / GB
		unit = "GB"
	case bytes >= MB:
		size = float64(bytes) / MB
		unit = "MB"
	case bytes >= KB:
		size = float64(bytes) / KB
		unit = "KB"
	default:
		size = float64(bytes)
		unit = "bytes"
	}

	// Format to 2 decimal places for larger units, no decimals for bytes
	if unit == "bytes" {
		return fmt.Sprintf("%.0f %s", size, unit)
	}
	return fmt.Sprintf("%.2f %s", size, unit)
}
