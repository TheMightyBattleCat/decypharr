package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

// statOnlyNNTP is a plain-TCP news server that answers STAT: 430 for the
// message IDs in missing, 223 for any other. BODY is always 430, so a
// repair pass started by mistake fails at once and leaves an attempt row.
type statOnlyNNTP struct {
	ln      net.Listener
	missing map[string]bool // message IDs without brackets

	mu    sync.Mutex
	asked map[string]int // STATs received, by message ID
}

func startStatOnlyNNTP(t *testing.T, missing ...string) *statOnlyNNTP {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &statOnlyNNTP{ln: ln, missing: map[string]bool{}, asked: map[string]int{}}
	for _, id := range missing {
		s.missing[id] = true
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serve(conn)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *statOnlyNNTP) port() int { return s.ln.Addr().(*net.TCPAddr).Port }

func (s *statOnlyNNTP) statsFor(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.asked[id]
}

func (s *statOnlyNNTP) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	_, _ = w.WriteString("200 fake ready\r\n")
	_ = w.Flush()
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(line, "STAT "):
			id := strings.Trim(strings.TrimPrefix(line, "STAT "), "<>")
			s.mu.Lock()
			s.asked[id]++
			s.mu.Unlock()
			if s.missing[id] {
				_, _ = w.WriteString("430 no such article\r\n")
			} else {
				_, _ = w.WriteString("223 0 <" + id + ">\r\n")
			}
		case strings.HasPrefix(line, "BODY "):
			_, _ = w.WriteString("430 no such article\r\n")
		case line == "DATE":
			_, _ = w.WriteString("111 20261210120000\r\n")
		case line == "QUIT":
			_, _ = w.WriteString("205 bye\r\n")
			_ = w.Flush()
			return
		default:
			_, _ = w.WriteString("500 unknown\r\n")
		}
		_ = w.Flush()
	}
}

func screenSegID(id string, i int) string { return fmt.Sprintf("%s-seg%03d@screen", id, i) }

// screenRelease stores one NZB entry whose file has n segments of 1000
// bytes each.
func screenRelease(t *testing.T, mgr *manager.Manager, id string, n int) (name, file string) {
	t.Helper()
	name, file = "Screen."+id, "Screen."+id+".mkv"
	size := int64(n) * 1000
	segs := make([]storage.NZBSegment, n)
	for i := range segs {
		segs[i] = storage.NZBSegment{
			Number: i + 1, MessageID: screenSegID(id, i), Bytes: 1000,
			StartOffset: int64(i) * 1000, EndOffset: int64(i+1) * 1000,
		}
	}
	nzb := &storage.NZB{
		ID: id, Name: name, TotalSize: size,
		Files: []storage.NZBFile{{NzbID: id, Name: file, Size: size, Segments: segs}},
	}
	if err := mgr.Usenet().AddNZBForTest(nzb); err != nil {
		t.Fatal(err)
	}
	if err := mgr.Storage().AddOrUpdate(&storage.Entry{
		InfoHash: id, Name: name, Protocol: config.ProtocolNZB, CreatedAt: time.Now(),
		Files:     map[string]*storage.File{file: {Name: file, Size: size, InfoHash: id, AddedOn: time.Now()}},
		Providers: map[string]*storage.ProviderEntry{},
	}); err != nil {
		t.Fatal(err)
	}
	return name, file
}

func postOverlayScreen(t *testing.T, s *Server, body []byte) *httptest.ResponseRecorder {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/overlay/screen", bytes.NewReader(body)).WithContext(ctx)
	s.handleOverlayScreen(rec, req)
	return rec
}

func screenBody(entry, file, nzbID string) []byte {
	raw, _ := json.Marshal(map[string]string{"entry": entry, "file": file, "nzb_id": nzbID})
	return raw
}

// "Screen" on a damaged file's row STATs every segment and reports the
// damage it would have, counting a segment already recorded dead once, as
// known damage, however the STAT answers. It writes nothing: the
// manifest's verdict and dead list stay as they were, a clean file with
// misses gets no manifest, and no PAR2 pass starts.
func TestOverlayScreen(t *testing.T) {
	const (
		damagedID = "scr-damaged"
		cleanID   = "scr-clean"
		segments  = 200
	)
	// The damaged file: segment 10 is recorded dead and still missing;
	// 50-54 are missing but not recorded (a run of 5, past the run cap of
	// 4). The clean file: 0-2 are missing, nothing recorded.
	missing := []string{screenSegID(damagedID, 10)}
	for i := 50; i <= 54; i++ {
		missing = append(missing, screenSegID(damagedID, i))
	}
	for i := 0; i <= 2; i++ {
		missing = append(missing, screenSegID(cleanID, i))
	}
	srv := startStatOnlyNNTP(t, missing...)

	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get().Usenet = config.Usenet{
		Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: srv.port(), MaxConnections: 4, Priority: 1}},
		MaxConnections: 4,
	}
	mgr := newTestManager(t)
	u, p := mgr.Usenet(), mgr.Par2Repair()
	if u == nil || p == nil {
		t.Fatal("setup: no usenet client or PAR2 worker")
	}
	damagedName, damagedFile := screenRelease(t, mgr, damagedID, segments)
	cleanName, cleanFile := screenRelease(t, mgr, cleanID, 20)
	if err := u.RecordOverlayDead(damagedID, damagedFile, 10, screenSegID(damagedID, 10), 1000); err != nil {
		t.Fatal(err)
	}

	before, err := u.OverlayManifest(damagedID)
	if err != nil || before.Files[damagedFile] == nil {
		t.Fatalf("setup: damaged manifest %+v, %v", before, err)
	}
	beforeEntry := *before.Files[damagedFile]
	// Any repair enqueue from the overlay store, whatever the automatic
	// repair gates would then decide.
	var enqMu sync.Mutex
	var enqueued []string
	u.SetOverlayRepairEnqueuer(func(nzbID string, _ int) {
		enqMu.Lock()
		defer enqMu.Unlock()
		enqueued = append(enqueued, nzbID)
	})
	beforeVerdict := u.OverlayVerdict(damagedID, damagedFile)
	beforeGen := u.OverlayManifestGeneration(damagedID)
	if u.OverlayEntryExists(cleanID) {
		t.Fatal("setup: the clean entry already has overlay state")
	}

	s := &Server{manager: mgr}
	rec := postOverlayScreen(t, s, screenBody(damagedName, damagedFile, damagedID))
	if rec.Code != http.StatusOK {
		t.Fatalf("screen damaged = %d %q, want 200", rec.Code, rec.Body.String())
	}
	var got usenet.OverlayScreenResult
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("screen damaged body %q: %v", rec.Body.String(), err)
	}
	want := usenet.OverlayScreenResult{
		Entry: damagedName, File: damagedFile,
		CurrentVerdict: string(beforeVerdict),
		TotalSegments:  segments, FileSize: segments * 1000,
		AlreadyDead: 1, NewlyMissing: 5,
		ProjectedTotalDead: 6, ProjectedRun: 5, ProjectedByteRatio: 6.0 / segments,
		WouldStayWithinCaps: false, ProjectedVerdict: "failed",
	}
	if got != want {
		t.Errorf("screen damaged =\n %+v\nwant\n %+v", got, want)
	}
	if got.CurrentVerdict == got.ProjectedVerdict {
		t.Fatalf("setup: current verdict %q equals the projected one, so a written verdict would not show", got.CurrentVerdict)
	}
	// A full screen, not a sample: every segment was asked about.
	for i := range segments {
		if srv.statsFor(screenSegID(damagedID, i)) == 0 {
			t.Errorf("segment %d was never STATed", i)
			break
		}
	}

	rec = postOverlayScreen(t, s, screenBody(cleanName, cleanFile, cleanID))
	if rec.Code != http.StatusOK {
		t.Fatalf("screen clean = %d %q, want 200", rec.Code, rec.Body.String())
	}
	var gotClean usenet.OverlayScreenResult
	if err := json.Unmarshal(rec.Body.Bytes(), &gotClean); err != nil {
		t.Fatal(err)
	}
	if gotClean.CurrentVerdict != "clean" || gotClean.NewlyMissing != 3 || gotClean.AlreadyDead != 0 || gotClean.TotalSegments != 20 {
		t.Errorf("screen clean = %+v, want verdict clean, 3 newly missing of 20, none recorded", gotClean)
	}

	// Nothing was written.
	after, err := u.OverlayManifest(damagedID)
	if err != nil || after.Files[damagedFile] == nil {
		t.Fatalf("damaged manifest after the screen: %+v, %v", after, err)
	}
	afterEntry := after.Files[damagedFile]
	if afterEntry.Verdict != beforeEntry.Verdict || !slices.Equal(afterEntry.DeadSegments, beforeEntry.DeadSegments) {
		t.Errorf("damaged file after the screen: verdict %q dead %+v; want %q %+v",
			afterEntry.Verdict, afterEntry.DeadSegments, beforeEntry.Verdict, beforeEntry.DeadSegments)
	}
	if v := u.OverlayVerdict(damagedID, damagedFile); v != beforeVerdict {
		t.Errorf("damaged verdict after the screen = %q, want %q", v, beforeVerdict)
	}
	if g := u.OverlayManifestGeneration(damagedID); g != beforeGen {
		t.Errorf("damaged manifest generation %d -> %d: the screen saved it", beforeGen, g)
	}
	if u.OverlayEntryExists(cleanID) {
		t.Errorf("the clean file's screen created overlay state")
	}
	if pending, err := u.OverlayPendingRepair(cleanID); err != nil || len(pending) != 0 {
		t.Errorf("clean entry pending repair after the screen: %v, %v; want none", pending, err)
	}

	// No PAR2 pass, for either entry. Give an enqueue a moment to show.
	time.Sleep(200 * time.Millisecond)
	attempts, err := mgr.Storage().ListPar2RepairAttempts()
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{damagedID, cleanID} {
		if p.IsRunning(id) || p.IsQueued(id) {
			t.Errorf("%s: a PAR2 pass is running or queued after the screen", id)
		}
	}
	if len(attempts) != 0 {
		t.Errorf("%d PAR2 repair attempts after the screen, want 0", len(attempts))
	}
	enqMu.Lock()
	defer enqMu.Unlock()
	if len(enqueued) != 0 {
		t.Errorf("the screen asked for repair passes: %v", enqueued)
	}
}

// The screen's refusals: a body that is not JSON is a 400, a row that
// names no entry is a 404, and nothing is STATed for either.
func TestOverlayScreenRefusals(t *testing.T) {
	srv := startStatOnlyNNTP(t)
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get().Usenet = config.Usenet{
		Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: srv.port(), MaxConnections: 4, Priority: 1}},
		MaxConnections: 4,
	}
	mgr := newTestManager(t)
	if mgr.Usenet() == nil {
		t.Fatal("setup: no usenet client")
	}
	_, file := screenRelease(t, mgr, "scr-refused", 5)
	s := &Server{manager: mgr}

	if rec := postOverlayScreen(t, s, []byte("{not json")); rec.Code != http.StatusBadRequest {
		t.Errorf("bad body = %d %q, want 400", rec.Code, rec.Body.String())
	}
	if rec := postOverlayScreen(t, s, screenBody("No.Such.Release", "x.mkv", "")); rec.Code != http.StatusNotFound {
		t.Errorf("unknown row = %d %q, want 404", rec.Code, rec.Body.String())
	}
	if rec := postOverlayScreen(t, s, screenBody("", file, "no-such-nzb")); rec.Code != http.StatusNotFound {
		t.Errorf("unknown nzb_id = %d %q, want 404", rec.Code, rec.Body.String())
	}
	for i := range 5 {
		if n := srv.statsFor(screenSegID("scr-refused", i)); n != 0 {
			t.Errorf("a refused screen STATed segment %d (%d times)", i, n)
		}
	}
	if mgr.Usenet().OverlayEntryExists("scr-refused") {
		t.Errorf("a refused screen created overlay state")
	}
}

// With no Usenet client the screen of a known row is a 503.
func TestOverlayScreenNoUsenet(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	mgr := newTestManager(t)
	if mgr.Usenet() != nil {
		t.Fatal("setup: a usenet client with no provider configured")
	}
	const id, name, file = "scr-nousenet", "Screen.NoUsenet", "Screen.NoUsenet.mkv"
	if err := mgr.Storage().AddOrUpdate(&storage.Entry{
		InfoHash: id, Name: name, Protocol: config.ProtocolNZB, CreatedAt: time.Now(),
		Files:     map[string]*storage.File{file: {Name: file, Size: 1000, InfoHash: id, AddedOn: time.Now()}},
		Providers: map[string]*storage.ProviderEntry{},
	}); err != nil {
		t.Fatal(err)
	}
	rec := postOverlayScreen(t, &Server{manager: mgr}, screenBody(name, file, id))
	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("no usenet = %d %q, want 503", rec.Code, rec.Body.String())
	}
}
