package webdav

import (
	"fmt"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/stanNthe5/stringbuf"
)

var pctHex = "0123456789ABCDEF"

// fastEscapePath returns a percent-encoded path, preserving '/'
// and only encoding bytes outside the unreserved set:
//
//	ALPHA / DIGIT / '-' / '_' / '.' / '~' / '/'
func fastEscapePath(p string) string {
	var b strings.Builder

	for i := 0; i < len(p); i++ {
		c := p[i]
		// unreserved (plus '/')
		if (c >= 'a' && c <= 'z') ||
			(c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') ||
			c == '-' || c == '_' ||
			c == '.' || c == '~' ||
			c == '/' {
			b.WriteByte(c)
		} else {
			b.WriteByte('%')
			b.WriteByte(pctHex[c>>4])
			b.WriteByte(pctHex[c&0xF])
		}
	}
	return b.String()
}

// escapePathElement percent-encodes name as a single path element: as
// fastEscapePath, but a '/' becomes %2F, and a name that is only "." or ".."
// is encoded whole so a client resolving the href keeps it as a name.
func escapePathElement(name string) string {
	if name == "." || name == ".." {
		return strings.Repeat("%2E", len(name))
	}
	return strings.ReplaceAll(fastEscapePath(name), "/", "%2F")
}

type entryItem struct {
	escHref string // already XML-safe + percent-escaped
	escName string
	size    int64
	isDir   bool
	modTime string
}

type httpRange struct{ start, end int64 }

// parseRange reads a Range header for a file of size bytes. It returns the
// satisfiable ranges and the number of well-formed range specs: a spec past
// the end counts in specs but is not in ranges. The unit is compared without
// case and may have spaces round it. Any spec that is not digits-dash-digits
// (a sign, a reversed range, garbage) makes the whole header invalid.
func parseRange(s string, size int64) (ranges []httpRange, specs int, err error) {
	if s == "" {
		return nil, 0, nil
	}
	unit, set, ok := strings.Cut(s, "=")
	if !ok || !strings.EqualFold(strings.TrimSpace(unit), "bytes") {
		return nil, 0, fmt.Errorf("invalid range")
	}

	for ra := range strings.SplitSeq(set, ",") {
		ra = strings.TrimSpace(ra)
		if ra == "" {
			continue
		}
		before, after, ok := strings.Cut(ra, "-")
		if !ok {
			return nil, 0, fmt.Errorf("invalid range")
		}
		start, end := strings.TrimSpace(before), strings.TrimSpace(after)
		var r httpRange
		if start == "" {
			i, ok := parseRangeInt(end)
			if !ok {
				return nil, 0, fmt.Errorf("invalid range")
			}
			specs++
			if i == 0 {
				continue // a zero-length suffix: unsatisfiable
			}
			if i > size {
				i = size
			}
			r.start = size - i
			r.end = size - 1
		} else {
			i, ok := parseRangeInt(start)
			if !ok {
				return nil, 0, fmt.Errorf("invalid range")
			}
			r.start = i
			if end == "" {
				r.end = size - 1
			} else {
				i, ok := parseRangeInt(end)
				if !ok || r.start > i {
					return nil, 0, fmt.Errorf("invalid range")
				}
				if i >= size {
					i = size - 1
				}
				r.end = i
			}
			specs++
		}
		if r.start > size-1 {
			continue
		}
		ranges = append(ranges, r)
	}
	return ranges, specs, nil
}

// parseRangeInt reads a range position: digits only, no sign.
func parseRangeInt(s string) (int64, bool) {
	if s == "" || strings.TrimLeft(s, "0123456789") != "" {
		return 0, false
	}
	i, err := strconv.ParseInt(s, 10, 64)
	return i, err == nil
}

// xmlEscape escapes the XML specials and drops the runes XML 1.0 does not
// allow at all (control characters other than tab, LF and CR, U+FFFE and
// U+FFFF; a byte that is not UTF-8 becomes U+FFFD), so a name stored with
// one still lists instead of making the whole PROPFIND answer unparseable.
func xmlEscape(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if (r < 0x20 && r != '\t' && r != '\n' && r != '\r') || r == 0xFFFE || r == 0xFFFF {
			continue
		}
		switch r {
		case '&':
			b.WriteString("&amp;")
		case '<':
			b.WriteString("&lt;")
		case '>':
			b.WriteString("&gt;")
		case '"':
			b.WriteString("&quot;")
		case '\'':
			b.WriteString("&apos;")
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}

func convertToXML(cleanPath string, currentInfo *manager.FileInfo, children []manager.FileInfo) stringbuf.StringBuf {
	entries := make([]entryItem, 0, len(children)+1)
	// AddOrUpdate the current file itself
	if currentInfo != nil {
		entries = append(entries, entryItem{
			escHref: xmlEscape(fastEscapePath(cleanPath)),
			escName: xmlEscape(currentInfo.Name()),
			isDir:   currentInfo.IsDir(),
			size:    currentInfo.Size(),
			modTime: currentInfo.ModTime().Format(time.RFC3339),
		})
	}

	// Each child's href is the escaped parent plus its name escaped as one
	// path element: joining the raw name would clean it ("..", "a//b") or
	// split it at a '/' it holds, so the href would name another path.
	parent := fastEscapePath(path.Join("/", cleanPath))
	if !strings.HasSuffix(parent, "/") {
		parent += "/"
	}
	for _, info := range children {

		nm := info.Name()
		href := parent + escapePathElement(nm)
		if info.IsDir() {
			href += "/"
		}

		entries = append(entries, entryItem{
			escHref: xmlEscape(href),
			escName: xmlEscape(nm),
			isDir:   info.IsDir(),
			size:    info.Size(),
			modTime: info.ModTime().Format(time.RFC3339),
		})
	}

	sb := stringbuf.New("")

	// XML header and main element
	_, _ = sb.WriteString(`<?xml version="1.0" encoding="UTF-8"?>`)
	_, _ = sb.WriteString(`<d:multistatus xmlns:d="DAV:">`)

	// AddOrUpdate responses for each entryItem
	for _, e := range entries {
		_, _ = sb.WriteString(`<d:response>`)
		_, _ = sb.WriteString(`<d:href>`)
		_, _ = sb.WriteString(e.escHref)
		_, _ = sb.WriteString(`</d:href>`)
		_, _ = sb.WriteString(`<d:propstat>`)
		_, _ = sb.WriteString(`<d:prop>`)

		if e.isDir {
			_, _ = sb.WriteString(`<d:resourcetype><d:collection/></d:resourcetype>`)
		} else {
			_, _ = sb.WriteString(`<d:resourcetype/>`)
			_, _ = sb.WriteString(`<d:getcontentlength>`)
			_, _ = sb.WriteString(strconv.FormatInt(e.size, 10))
			_, _ = sb.WriteString(`</d:getcontentlength>`)
		}

		_, _ = sb.WriteString(`<d:getlastmodified>`)
		_, _ = sb.WriteString(e.modTime)
		_, _ = sb.WriteString(`</d:getlastmodified>`)

		_, _ = sb.WriteString(`<d:displayname>`)
		_, _ = sb.WriteString(e.escName)
		_, _ = sb.WriteString(`</d:displayname>`)

		_, _ = sb.WriteString(`</d:prop>`)
		_, _ = sb.WriteString(`<d:status>HTTP/1.1 200 OK</d:status>`)
		_, _ = sb.WriteString(`</d:propstat>`)
		_, _ = sb.WriteString(`</d:response>`)
	}

	// Close root element
	_, _ = sb.WriteString(`</d:multistatus>`)
	return sb
}
