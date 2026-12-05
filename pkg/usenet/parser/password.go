package parser

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strings"
	"unicode/utf8"

	"golang.org/x/net/html/charset"
)

// ErrArchivePassword reports an archive whose data is encrypted and that no
// known password opens. It never means the posting is dead: the same NZB
// imports once the right password is supplied, so it must stay out of the
// dead-posting cache.
var ErrArchivePassword = errors.New("archive is encrypted and no known password opens it")

// namePasswordPattern matches SABnzbd's "Name{{password}}.nzb" convention.
var namePasswordPattern = regexp.MustCompile(`\{\{(.+?)\}\}`)

// SplitNamePassword removes a SABnzbd-style "{{password}}" from an NZB name
// and returns the cleaned name and the password. A name without one is
// returned unchanged with an empty password.
func SplitNamePassword(name string) (string, string) {
	loc := namePasswordPattern.FindAllStringSubmatchIndex(name, -1)
	if len(loc) == 0 {
		return name, ""
	}
	last := loc[len(loc)-1]
	password := name[last[2]:last[3]]
	clean := strings.TrimSpace(name[:last[0]]) + name[last[1]:]
	return strings.TrimSpace(clean), password
}

// MovePasswordIntoNZB moves a "{{password}}" in name, and any extra
// passwords, into the NZB as <meta type="password"> entries, so every later
// parse of the stored NZB - restarts, re-claims, backfills - sees them. The
// returned name has the password removed: it names folders and is matched by
// the Arrs, and must not carry a secret into logs.
func MovePasswordIntoNZB(name string, content []byte, extra ...string) (string, []byte) {
	name, fromName := SplitNamePassword(name)
	for _, pw := range append([]string{fromName}, extra...) {
		content = WithPasswordMeta(content, pw)
	}
	return name, content
}

// WithPasswordMeta returns content with password listed as a
// <meta type="password"> in its <head>, adding the head when there is none.
// Content that already lists the password, or whose root is not an <nzb>
// element, is returned unchanged. Only the meta is added: every other byte
// of the document stays as it was.
func WithPasswordMeta(content []byte, password string) []byte {
	password = strings.TrimSpace(password)
	if password == "" || len(content) == 0 {
		return content
	}
	for _, have := range headPasswords(content) {
		if have == password {
			return content
		}
	}
	at, drop, wrap, ok := passwordMetaPlace(content)
	if !ok {
		return content
	}
	meta := `<meta type="password">` + escapePassword(password) + `</meta>`
	if wrap {
		meta = "<head>" + meta + "</head>"
	}
	out := make([]byte, 0, len(content)+len(meta))
	out = append(out, content[:at]...)
	out = append(out, meta...)
	return append(out, content[at+drop:]...)
}

// passwordMetaPlace finds where a password meta goes in an NZB: the offset
// of the root's first <head>'s end tag (last in the head: the NZB's own
// passwords are tried first); or, with wrap set, the offset of an empty
// <head/> with its length in drop, or - when the root's first child is not
// a head - the offset just after the root's start tag. It walks the
// document's tokens, so markup quoted in a comment, directive or processing
// instruction is never taken for the real thing, and it stops there: the
// files are never read. ok is false when the root is not <nzb> or the
// document breaks before the place is found.
func passwordMetaPlace(content []byte) (at, drop int, wrap, ok bool) {
	// The decoder's offsets must be offsets into content, so it reads the
	// bytes without converting them: every byte outside ASCII is read as a
	// letter, which in the ASCII-compatible encodings NZBs use leaves the
	// markup where it is and keeps non-UTF-8 text from failing the read.
	decoder := xml.NewDecoder(&asciiMaskReader{data: content})
	decoder.CharsetReader = func(_ string, r io.Reader) (io.Reader, error) { return r, nil }
	decoder.Strict = false
	depth := 0
	afterRoot := -1
	inHead := false
	for {
		before := int(decoder.InputOffset())
		tok, err := decoder.Token()
		if err != nil {
			return 0, 0, false, false
		}
		switch t := tok.(type) {
		case xml.StartElement:
			depth++
			switch {
			case depth == 1:
				if t.Name.Local != "nzb" {
					return 0, 0, false, false
				}
				afterRoot = int(decoder.InputOffset())
				if bytes.HasSuffix(content[:afterRoot], []byte("/>")) {
					return 0, 0, false, false // an empty <nzb/>: no files to open
				}
			case depth == 2 && t.Name.Local == "head":
				end := int(decoder.InputOffset())
				if bytes.HasSuffix(content[:end], []byte("/>")) {
					return before, end - before, true, true
				}
				inHead = true
			case depth == 2:
				return afterRoot, 0, true, true
			}
		case xml.EndElement:
			switch {
			case inHead && depth == 2:
				return before, 0, false, true
			case depth == 1:
				return afterRoot, 0, true, true
			}
			depth--
		}
	}
}

// asciiMaskReader reads data with every byte outside ASCII replaced by 'x'.
type asciiMaskReader struct {
	data []byte
	pos  int
}

func (r *asciiMaskReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	for i := range p[:n] {
		if p[i] >= utf8.RuneSelf {
			p[i] = 'x'
		}
	}
	r.pos += n
	return n, nil
}

func (r *asciiMaskReader) ReadByte() (byte, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	b := r.data[r.pos]
	r.pos++
	if b >= utf8.RuneSelf {
		b = 'x'
	}
	return b, nil
}

// escapePassword returns password as XML character data holding ASCII only:
// every other rune is a numeric character reference, so it reads back the
// same whatever encoding the document it is spliced into declares.
func escapePassword(password string) string {
	var escaped bytes.Buffer
	_ = xml.EscapeText(&escaped, []byte(password))
	var out strings.Builder
	for _, r := range escaped.String() {
		if r < utf8.RuneSelf {
			out.WriteRune(r)
		} else {
			fmt.Fprintf(&out, "&#x%X;", r)
		}
	}
	return out.String()
}

// headPasswords returns the password metas in an NZB's head, stopping at
// the first <file>.
func headPasswords(content []byte) []string {
	decoder := xml.NewDecoder(bytes.NewReader(content))
	decoder.CharsetReader = charset.NewReaderLabel
	decoder.Strict = false
	var passwords []string
	for {
		tok, err := decoder.Token()
		if err != nil { // io.EOF or a malformed document: what was read stands
			return passwords
		}
		start, ok := tok.(xml.StartElement)
		if !ok {
			continue
		}
		switch start.Name.Local {
		case "file":
			return passwords
		case "meta":
			var md nzbMeta
			if decoder.DecodeElement(&md, &start) == nil && md.isPassword() {
				passwords = append(passwords, md.value())
			}
		}
	}
}

// nzbMeta is one <meta> of an NZB head.
type nzbMeta struct {
	Type  string `xml:"type,attr"`
	Value string `xml:",chardata"`
}

func (m nzbMeta) isPassword() bool {
	return strings.EqualFold(strings.TrimSpace(m.Type), "password") && m.value() != ""
}

func (m nzbMeta) value() string { return strings.TrimSpace(m.Value) }

// passwordCandidates joins password lists in order, dropping blanks and
// repeats.
func passwordCandidates(lists ...[]string) []string {
	var out []string
	seen := make(map[string]bool)
	for _, list := range lists {
		for _, pw := range list {
			pw = strings.TrimSpace(pw)
			if pw == "" || seen[pw] {
				continue
			}
			seen[pw] = true
			out = append(out, pw)
		}
	}
	return out
}
