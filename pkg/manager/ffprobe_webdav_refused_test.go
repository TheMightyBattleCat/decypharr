package manager

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// A 4xx from our own WebDAV (wrong port or url_base, a refused token) means
// the check cannot be made. The import is admitted after one probe per file,
// with no retry or back-off, flagged for the next sweep, and one WARN says
// where the probe went, without its token.
func TestFFProbeImportGate_WebDAVRefusalAdmitsAtOnce(t *testing.T) {
	saved := ffprobeImportRetryBackoffs
	ffprobeImportRetryBackoffs = []time.Duration{time.Millisecond, time.Millisecond}
	t.Cleanup(func() { ffprobeImportRetryBackoffs = saved })

	const (
		token = "secret-probe-token"
		base  = "http://127.0.0.1:1/wrong/webdav/"
	)
	for name, status := range map[string]string{
		"404":     "404 Not Found",
		"401":     "401 Unauthorized (authorization failed)",
		"generic": "4XX Client Error, but not one of 40{0,1,3,4}",
	} {
		t.Run(name, func(t *testing.T) {
			config.Reset()
			config.SetConfigPath(t.TempDir())
			t.Cleanup(config.Reset)
			cfg := config.Get()
			cfg.Repair.FFProbeOnImport = true

			checker, runs := failingFFProbe(t, base+"x.mkv: Server returned "+status, 1000)
			var logs bytes.Buffer
			checker.logger = zerolog.New(&logs)
			checker.baseURL = base
			checker.mintToken = func(string, string, time.Duration) (string, func()) { return token, func() {} }

			store, err := storage.NewStorage(filepath.Join(t.TempDir(), "db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = store.Close() })
			m := &Manager{
				storage: store, config: cfg, ctx: t.Context(), arr: arr.NewStorage(), logger: zerolog.Nop(),
				clients: xsync.NewMap[string, debrid.Client](), processingEntries: xsync.NewMap[string, struct{}](),
			}
			d := NewDownloadManager(m)
			d.ffprobeImportOnce.Do(func() { d.ffprobeImportChecker = checker })

			files := map[string]*storage.File{}
			for _, n := range []string{"Show.S01E01.mkv", "Show.S01E02.mkv"} {
				files[n] = &storage.File{Name: n, Size: 1 << 20, InfoHash: "refused-id"}
			}
			entry := &storage.Entry{
				InfoHash: "refused-id", Name: "Show.S01.1080p", Protocol: config.ProtocolNZB,
				Files: files, Providers: map[string]*storage.ProviderEntry{},
			}

			if err := d.ffprobeImportGate(entry); err != nil {
				t.Fatalf("gate rejected the import: %v", err)
			}
			if got := runs(); got != len(files) {
				t.Errorf("ffprobe ran %d times, want once per file (%d)", got, len(files))
			}
			health, err := store.GetEntryHealth(entry.Name)
			if err != nil || health == nil || !health.Dirty {
				t.Errorf("entry not flagged for the next sweep: %+v, err=%v", health, err)
			}

			var warns []string
			for _, line := range strings.Split(logs.String(), "\n") {
				if strings.Contains(line, "cannot reach decypharr's own WebDAV") {
					warns = append(warns, line)
				}
			}
			if len(warns) != 1 {
				t.Fatalf("got %d WebDAV warnings, want 1:\n%s", len(warns), logs.String())
			}
			for _, want := range []string{`"level":"warn"`, base + "__internal__/refused-id/Show.S01E0", status} {
				if !strings.Contains(warns[0], want) {
					t.Errorf("warning lacks %q: %s", want, warns[0])
				}
			}
			if strings.Contains(logs.String(), token) {
				t.Errorf("the probe token reached the log:\n%s", logs.String())
			}
		})
	}
}
