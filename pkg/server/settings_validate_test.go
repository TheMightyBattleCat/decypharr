package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// settingsBody builds a save body that sets one dotted key.
func settingsBody(t *testing.T, key string, val any) string {
	t.Helper()
	parts := strings.Split(key, ".")
	var v any = val
	for i := len(parts) - 1; i >= 0; i-- {
		v = map[string]any{parts[i]: v}
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// liveSetting reads one dotted key from the live config as JSON.
func liveSetting(t *testing.T, key string) string {
	t.Helper()
	b, err := json.Marshal(config.Get())
	if err != nil {
		t.Fatal(err)
	}
	var cur any
	if err := json.Unmarshal(b, &cur); err != nil {
		t.Fatal(err)
	}
	for _, p := range strings.Split(key, ".") {
		m, _ := cur.(map[string]any)
		cur = m[p]
	}
	out, _ := json.Marshal(cur)
	return string(out)
}

// restoreConfigAfter puts the live config back when the test ends, so a
// control case that saves does not leak its value into later tests.
func restoreConfigAfter(t *testing.T) {
	t.Helper()
	saved, err := config.Get().Clone()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = config.Update(func(c *config.Config) error {
			*c = *saved
			return nil
		})
	})
}

// A Settings save refuses a value its reader cannot use, naming the field,
// and stores nothing: before, each of these was saved as typed and answered
// success, and the code then fell back to a default or, for
// refresh_interval, scheduled no queue-processing job at all.
func TestHandleUpdateConfig_RefusesValuesTheirReadersCannotUse(t *testing.T) {
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}
	cases := []struct {
		key string
		val any
	}{
		{"refresh_interval", "0s"},
		{"refresh_interval", "-1m"},
		{"refresh_interval", "30"},
		{"remove_stalled_after", "xyz"},
		{"repair.schedule", "not a schedule"},
		{"repair.stop_schedule", "whenever"},
		{"repair.recheck_interval", "abc"},
		{"repair.workers", 100000},
		{"repair.nntp_connection_percent", 500},
		{"usenet.max_connections", -3},
		{"usenet.availability_sample_percent", 500},
		{"usenet.read_ahead", "lots"},
		{"usenet.processing_timeout", "-5m"},
		{"mount.dfs.chunk_size", "0"},
		{"mount.dfs.disk_cache_size", "-1GB"},
		{"min_file_size", "abc"},
		{"max_file_size", "-5GB"},
		{"default_download_action", "rm -rf"},
		{"log_level", "loud"},
		{"strm.delivery_mode", "teleport"},
		{"repair.strategy", "per_torrent"},
		{"repair.source", "elsewhere"},
		{"mount.type", "floppy"},
		{"share_cache.max_age", "x"},
		{"share_cache.max_age", "2d"},
		{"share_cache.max_age", "0s"},
	}
	for _, cs := range cases {
		t.Run(fmt.Sprintf("%s=%v", cs.key, cs.val), func(t *testing.T) {
			restoreConfigAfter(t)
			before := liveSetting(t, cs.key)
			onDisk, _ := os.ReadFile(config.Get().JsonFile())

			rec := httptest.NewRecorder()
			s.handleUpdateConfig(rec, httptest.NewRequest(http.MethodPost, "/api/config",
				strings.NewReader(settingsBody(t, cs.key, cs.val))))

			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), cs.key) {
				t.Fatalf("status = %d, body: %s; want %d naming %s", rec.Code, strings.TrimSpace(rec.Body.String()), http.StatusBadRequest, cs.key)
			}
			if after := liveSetting(t, cs.key); after != before {
				t.Errorf("live %s changed from %s to %s", cs.key, before, after)
			}
			if now, _ := os.ReadFile(config.Get().JsonFile()); !bytes.Equal(now, onDisk) {
				t.Errorf("config.json was rewritten")
			}
		})
	}

	// min above max, both valid on their own.
	t.Run("min_file_size above max_file_size", func(t *testing.T) {
		restoreConfigAfter(t)
		rec := httptest.NewRecorder()
		s.handleUpdateConfig(rec, httptest.NewRequest(http.MethodPost, "/api/config",
			strings.NewReader(`{"min_file_size":"10GB","max_file_size":"5GB"}`)))
		if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "min_file_size") {
			t.Fatalf("status = %d, body: %s; want 400 naming min_file_size", rec.Code, rec.Body.String())
		}
	})
}

// Values the readers accept still save: the check must not refuse a
// schedule, a level spelling or a zero that means "the default".
func TestHandleUpdateConfig_AcceptsValuesTheirReadersUse(t *testing.T) {
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}
	cases := []struct {
		key string
		val any
	}{
		{"refresh_interval", "45s"},
		{"refresh_interval", "12:00"},
		{"repair.schedule", "03:00"},
		{"repair.schedule", "0 3 * * *"},
		{"repair.recheck_interval", "2d"},
		{"repair.strategy", "per_file"},
		{"repair.workers", 0},
		{"repair.nntp_connection_percent", 0},
		{"repair.nntp_connection_percent", 100},
		{"usenet.max_connections", 0},
		{"usenet.read_ahead", "32MB"},
		{"usenet.buffer_memory", "0"},
		{"mount.dfs.chunk_size", "8MB"},
		{"min_file_size", "1GB"},
		{"max_file_size", "0"},
		{"log_level", "warning"},
		{"log_file_level", "DEBUG"},
		{"strm.delivery_mode", "redirect"},
		{"default_download_action", "none"},
		{"share_cache.max_age", "6h"},
		{"share_cache.max_age", ""},
	}
	for _, cs := range cases {
		t.Run(fmt.Sprintf("%s=%v", cs.key, cs.val), func(t *testing.T) {
			restoreConfigAfter(t)
			rec := httptest.NewRecorder()
			s.handleUpdateConfig(rec, httptest.NewRequest(http.MethodPost, "/api/config",
				strings.NewReader(settingsBody(t, cs.key, cs.val))))
			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, body: %s; want 200", rec.Code, strings.TrimSpace(rec.Body.String()))
			}
		})
	}
}
