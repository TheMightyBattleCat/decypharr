package server

import (
	"bufio"
	"bytes"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

const (
	rangeTestSegment = 4096
	rangeTestParts   = 3
	rangeTestName    = "Movie.2023.mkv"
	rangeTestEntry   = "Movie.2023"
)

// rangeTestArticle yEnc-encodes one part. Every byte is escaped where the
// protocol needs it, and a leading dot is escaped so nothing is dot-stuffed.
func rangeTestArticle(part int, data []byte) string {
	var b strings.Builder
	offset := (part - 1) * rangeTestSegment
	fmt.Fprintf(&b, "=ybegin part=%d total=%d line=128 size=%d name=%s\r\n",
		part, rangeTestParts, rangeTestParts*rangeTestSegment, rangeTestName)
	fmt.Fprintf(&b, "=ypart begin=%d end=%d\r\n", offset+1, offset+len(data))
	col := 0
	for _, c := range data {
		e := c + 42
		switch e {
		case 0x00, 0x09, 0x0A, 0x0D, 0x20, '.', '=':
			b.WriteByte('=')
			e += 64
		}
		b.WriteByte(e)
		if col++; col >= 128 {
			b.WriteString("\r\n")
			col = 0
		}
	}
	if col > 0 {
		b.WriteString("\r\n")
	}
	fmt.Fprintf(&b, "=yend size=%d part=%d pcrc32=%08x\r\n", len(data), part, crc32.ChecksumIEEE(data))
	return b.String()
}

// rangeTestNNTP serves the articles by message ID and returns its port.
func rangeTestNNTP(t *testing.T, articles map[string]string) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	serve := func(c net.Conn) {
		defer c.Close()
		r := bufio.NewReader(c)
		if _, err := io.WriteString(c, "200 ready\r\n"); err != nil {
			return
		}
		for {
			line, err := r.ReadString('\n')
			if err != nil {
				return
			}
			cmd, arg, _ := strings.Cut(strings.TrimRight(line, "\r\n"), " ")
			id := strings.Trim(arg, "<>")
			body, found := articles[id]
			reply := "500 unknown command\r\n"
			switch strings.ToUpper(cmd) {
			case "AUTHINFO":
				reply = "281 ok\r\n"
				if strings.HasPrefix(arg, "USER ") {
					reply = "381 password\r\n"
				}
			case "DATE":
				reply = "111 20260101000000\r\n"
			case "STAT":
				reply = "430 no such article\r\n"
				if found {
					reply = "223 0 <" + id + ">\r\n"
				}
			case "BODY":
				reply = "430 no such article\r\n"
				if found {
					reply = "222 0 <" + id + ">\r\n" + body + ".\r\n"
				}
			case "QUIT":
				return
			}
			if _, err := io.WriteString(c, reply); err != nil {
				return
			}
		}
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go serve(c)
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

// newDownloadRangeServer builds the real server over one Usenet file held by
// a local fake news server, and returns the file's download URL and bytes.
func newDownloadRangeServer(t *testing.T) (string, []byte) {
	t.Helper()
	want := make([]byte, rangeTestParts*rangeTestSegment)
	for i := range want {
		want[i] = byte(i*7 + i/251)
	}

	const nzbID = "range-test-nzb"
	articles := map[string]string{}
	file := storage.NZBFile{
		NzbID: nzbID, Name: rangeTestName, Size: int64(len(want)),
		Groups: []string{"alt.test"}, FileType: storage.NZBFileTypeMedia,
	}
	for i := range rangeTestParts {
		off := i * rangeTestSegment
		id := fmt.Sprintf("range-%d@test", i+1)
		articles[id] = rangeTestArticle(i+1, want[off:off+rangeTestSegment])
		file.Segments = append(file.Segments, storage.NZBSegment{
			Number: i + 1, MessageID: id, Bytes: rangeTestSegment,
			StartOffset: int64(off), EndOffset: int64(off + rangeTestSegment - 1), Group: "alt.test",
		})
	}
	port := rangeTestNNTP(t, articles)

	installWithoutLogin(t, "/")
	cfg := config.Get()
	oldUsenet := cfg.Usenet
	cfg.Usenet = config.Usenet{
		Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: port, Username: "u", Password: "p", MaxConnections: 4}},
		MaxConnections: 4, ProcessingMaxConnections: 4, DiskBufferPath: t.TempDir(),
	}
	t.Cleanup(func() { cfg.Usenet = oldUsenet })

	m, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = m.Stop() })
	if m.Usenet() == nil {
		t.Fatal("test setup: no usenet client")
	}
	t.Cleanup(func() { _ = m.Usenet().Close() })

	if err := m.Usenet().AddNZBForTest(&storage.NZB{
		ID: nzbID, Name: rangeTestEntry, Files: []storage.NZBFile{file},
		TotalSize: file.Size, Status: "completed", Downloaded: true,
	}); err != nil {
		t.Fatal(err)
	}
	if err := m.Storage().AddOrUpdate(&storage.Entry{
		InfoHash: nzbID, Name: rangeTestEntry, Protocol: config.ProtocolNZB, IsComplete: true,
		Files: map[string]*storage.File{
			rangeTestName: {Name: rangeTestName, Size: file.Size, InfoHash: nzbID},
		},
	}); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(New(m).router)
	t.Cleanup(srv.Close)
	return srv.URL + "/api/browse/download/" + rangeTestEntry + "/" + rangeTestName, want
}

func TestBrowseDownloadServesRanges(t *testing.T) {
	url, want := newDownloadRangeServer(t)
	size := len(want)

	get := func(t *testing.T, headers map[string]string) (*http.Response, []byte) {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("status %d: reading the body: %v", resp.StatusCode, err)
		}
		return resp, body
	}

	check := func(t *testing.T, resp *http.Response, body []byte, status int, wantBody []byte, contentRange string) {
		t.Helper()
		if resp.StatusCode != status {
			t.Fatalf("status %d, want %d", resp.StatusCode, status)
		}
		if !bytes.Equal(body, wantBody) {
			t.Fatalf("body is %d bytes, want %d bytes of the file (or they differ)", len(body), len(wantBody))
		}
		if got := resp.Header.Get("Content-Range"); got != contentRange {
			t.Errorf("Content-Range %q, want %q", got, contentRange)
		}
		if got := resp.Header.Get("Accept-Ranges"); got != "bytes" {
			t.Errorf("Accept-Ranges %q, want bytes", got)
		}
		if got := resp.Header.Get("Content-Disposition"); !strings.HasPrefix(got, "attachment;") {
			t.Errorf("Content-Disposition %q, want an attachment", got)
		}
	}

	resp, body := get(t, nil)
	check(t, resp, body, http.StatusOK, want, "")
	etag := resp.Header.Get("ETag")
	modified := resp.Header.Get("Last-Modified")

	t.Run("range across two articles", func(t *testing.T) {
		resp, body := get(t, map[string]string{"Range": "bytes=4000-4199"})
		check(t, resp, body, http.StatusPartialContent, want[4000:4200], fmt.Sprintf("bytes 4000-4199/%d", size))
	})
	t.Run("resume", func(t *testing.T) {
		for _, validator := range []string{etag, modified} {
			resp, body := get(t, map[string]string{"Range": "bytes=9000-", "If-Range": validator})
			check(t, resp, body, http.StatusPartialContent, want[9000:], fmt.Sprintf("bytes 9000-%d/%d", size-1, size))
		}
	})
	t.Run("file changed since the first part", func(t *testing.T) {
		resp, body := get(t, map[string]string{"Range": "bytes=9000-", "If-Range": `"other"`})
		check(t, resp, body, http.StatusOK, want, "")
	})
	t.Run("several ranges are ignored", func(t *testing.T) {
		resp, body := get(t, map[string]string{"Range": "bytes=0-1,4-5"})
		check(t, resp, body, http.StatusOK, want, "")
	})
	t.Run("past the end", func(t *testing.T) {
		resp, body := get(t, map[string]string{"Range": fmt.Sprintf("bytes=%d-", size)})
		if resp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
			t.Fatalf("status %d, want 416", resp.StatusCode)
		}
		if len(body) != 0 {
			t.Errorf("416 carried %d bytes", len(body))
		}
		if got, want := resp.Header.Get("Content-Range"), fmt.Sprintf("bytes */%d", size); got != want {
			t.Errorf("Content-Range %q, want %q", got, want)
		}
	})
}
