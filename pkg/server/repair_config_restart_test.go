package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
)

// The repair settings save restarts the services when it changes a setting
// read only at start-up (nntp_connection_percent here), and says so; a save
// of a live repair setting applies without one.
func TestHandleUpdateRepairConfig_StartupSettingRestarts(t *testing.T) {
	previousPath := config.GetMainPath()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(func() {
		config.Reset()
		config.SetConfigPath(previousPath)
	})
	s := &Server{logger: zerolog.Nop(), manager: newSettingsTestManager(t)}
	restarts := make(chan struct{}, 4)
	s.SetRestartFunc(func() { restarts <- struct{}{} })

	save := func(body string) (bool, config.RepairConfig) {
		t.Helper()
		rec := httptest.NewRecorder()
		s.handleUpdateRepairConfig(rec, httptest.NewRequest(http.MethodPut, "/api/repair/config", strings.NewReader(body)))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: status = %d, body: %s", body, rec.Code, rec.Body.String())
		}
		var reply struct {
			config.RepairConfig
			Restarted *bool `json:"restarted"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &reply); err != nil {
			t.Fatalf("%s: reply: %v (%s)", body, err, rec.Body.String())
		}
		if reply.Restarted == nil {
			t.Fatalf("%s: reply has no restarted field: %s", body, rec.Body.String())
		}
		return *reply.Restarted, reply.RepairConfig
	}
	restarted := func() bool {
		select {
		case <-restarts:
			return true
		case <-time.After(time.Second):
			return false
		}
	}

	// A live repair setting: saved and applied, no restart.
	got, reply := save(`{"pad_max_run_segments":7}`)
	if got || reply.PadMaxRunSegments != 7 {
		t.Fatalf("live setting: restarted = %v, pad_max_run_segments = %d; want false, 7", got, reply.PadMaxRunSegments)
	}
	if restarted() {
		t.Fatal("live setting: the restart hook ran")
	}

	// nntp_connection_percent is read when the NNTP client is built.
	was, want := config.Get().Repair.NNTPConnectionPercent, 35
	if was == want {
		want = 40
	}
	got, reply = save(`{"nntp_connection_percent":` + strconv.Itoa(want) + `}`)
	if !got {
		t.Fatal("nntp_connection_percent: reply says no restart")
	}
	if saved := persistedRepair(t).NNTPConnectionPercent; reply.NNTPConnectionPercent != want || saved != want {
		t.Fatalf("nntp_connection_percent: reply %d, saved %d; want %d", reply.NNTPConnectionPercent, saved, want)
	}
	if !restarted() {
		t.Fatal("nntp_connection_percent: the restart hook did not run")
	}
}
