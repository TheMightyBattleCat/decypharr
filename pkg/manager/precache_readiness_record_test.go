package manager

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

// recordReadinessSoon runs recordReadiness beside the test and fails if it
// does not return within 2 s: the forward walk calls it and must not be
// held by the damage wait.
func recordReadinessSoon(t *testing.T, p *Precache, ref walkIdentity, entry *storage.Entry) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.recordReadiness(ref, entry, "e02.mkv", 100)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("recordReadiness held the walk while the damage is waited on")
	}
}

func damageE02(t *testing.T, p *Precache, segments int) {
	t.Helper()
	for i := 0; i < segments; i++ {
		if err := p.manager.usenet.RecordOverlayDead("h1", "e02.mkv", i, "<seg"+string(rune('a'+i))+"@test>", 50); err != nil {
			t.Fatal(err)
		}
	}
}

func readinessRows(p *Precache) map[string]EpisodeReadiness {
	p.readinessMu.Lock()
	defer p.readinessMu.Unlock()
	out := make(map[string]EpisodeReadiness, len(p.readiness))
	for k, v := range p.readiness {
		out[k] = v
	}
	return out
}

// A burst episode with no damage gets a clean row and one "cached, clean"
// notification, and nothing waits on it.
func TestRecordReadinessCleanEpisode(t *testing.T) {
	p, entry, got := newSettleTestPrecache(t)
	recordReadinessSoon(t, p, walkIdentity{}, entry)

	rows := readinessRows(p)
	if r := rows["h1:e02.mkv"]; len(rows) != 1 || !r.Clean || r.SegmentsPending != 0 || r.EntryName != entry.Name {
		t.Fatalf("rows = %+v, want one clean row for e02.mkv", rows)
	}
	if p.InflightHas("h1", "e02.mkv") {
		t.Fatal("a clean episode is held in flight")
	}
	msgs := waitMsgs(got, 1)
	if len(msgs) != 1 || msgs[0] != "Next episode cached, clean: Show.S01E02 / e02.mkv" {
		t.Fatalf("notifications = %q, want one clean", msgs)
	}
}

// An overlay that cannot be read gives no verdict: the row is neither clean
// nor damaged, nothing is announced, and nothing waits on it.
func TestRecordReadinessUnreadableOverlayGivesNoVerdict(t *testing.T) {
	p, entry, got := newSettleTestPrecache(t)
	dir := filepath.Join(config.GetMainPath(), "usenet", "overlay", "h1")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifest.json"), []byte("{not json"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.overlayPendingCount(entry, "e02.mkv"); ok {
		t.Fatal("test set-up: the overlay still reads")
	}

	recordReadinessSoon(t, p, walkIdentity{}, entry)

	r, ok := readinessRows(p)["h1:e02.mkv"]
	if !ok || r.Clean || r.SegmentsPending != 0 || r.SegmentsRepaired != 0 {
		t.Fatalf("row = %+v (%v), want one with no verdict", r, ok)
	}
	if p.InflightHas("h1", "e02.mkv") {
		t.Fatal("an unverified episode is held in flight")
	}
	time.Sleep(500 * time.Millisecond) // sends are asynchronous
	if msgs := got.list(); len(msgs) != 0 {
		t.Fatalf("notifications = %q, want none", msgs)
	}
}

// A burst episode with damage is recorded as still damaged and waited on
// beside the walk: recordReadiness returns at once, the file stays in
// flight, and when the repair lands the wait's next poll marks the row
// repaired and announces it once. The repaired segments are persisted after
// a delay; a stop during it releases the file.
func TestRecordReadinessWaitsForTheRepairBesideTheWalk(t *testing.T) {
	if testing.Short() {
		t.Skip("waits one 5 s readiness poll")
	}
	p, entry, got := newSettleTestPrecache(t)
	damageE02(t, p, 2)

	recordReadinessSoon(t, p, walkIdentity{}, entry)

	if r := readinessRows(p)["h1:e02.mkv"]; r.Clean || r.SegmentsPending != 2 {
		t.Fatalf("row while waiting = %+v, want 2 pending", r)
	}
	if !p.InflightHas("h1", "e02.mkv") {
		t.Fatal("the waited-on file is not in flight")
	}
	if msgs := got.list(); len(msgs) != 0 {
		t.Fatalf("notifications before the repair = %q, want none", msgs)
	}

	for i := 0; i < 2; i++ {
		if err := p.manager.usenet.OverlayWritePatch("h1", "e02.mkv", i, []byte(strings.Repeat("x", 50))); err != nil {
			t.Fatal(err)
		}
	}
	msgs := waitMsgs(got, 1)
	if len(msgs) != 1 || msgs[0] != "Next episode cached, 2 segment(s) repaired ahead of time: Show.S01E02 / e02.mkv" {
		t.Fatalf("notifications = %q, want one repaired", msgs)
	}
	if r := readinessRows(p)["h1:e02.mkv"]; r.SegmentsRepaired != 2 || r.SegmentsPending != 0 {
		t.Fatalf("row after the repair = %+v, want 2 repaired", r)
	}
	if n := p.rewarmCount(); n != 0 {
		t.Fatalf("rewarm targets = %d, want none (nothing was re-grabbed)", n)
	}
	if !p.InflightHas("h1", "e02.mkv") {
		t.Fatal("released before the repaired segments were persisted")
	}
	p.cancel()
	waitUntil(t, "the file to leave flight after the stop", func() bool { return !p.InflightHas("h1", "e02.mkv") })
}

// A damaged episode whose entry is deleted while it is waited on (a re-grab
// replaced it) loses its row, announces nothing, and is queued to be warmed
// again once Sonarr imports the replacement.
func TestRecordReadinessEntryGoneQueuesRewarm(t *testing.T) {
	if testing.Short() {
		t.Skip("waits one 5 s readiness poll")
	}
	p, entry, got := newSettleTestPrecache(t)
	p.storeReadiness(EpisodeReadiness{InfoHash: "other", Filename: "x.mkv", Clean: true})
	damageE02(t, p, 1)
	ref := walkIdentity{arr: &arr.Arr{Name: "sonarr"}, seriesName: "Show", seriesId: 9, seasonNumber: 1, episodeNumber: 2}

	recordReadinessSoon(t, p, ref, entry)
	if err := p.manager.storage.Delete("h1"); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(precacheRepairPollInterval + 3*time.Second)
	for p.InflightHas("h1", "e02.mkv") && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if p.InflightHas("h1", "e02.mkv") {
		t.Fatal("the wait did not end after the entry was deleted")
	}
	if r, ok := readinessRows(p)["h1:e02.mkv"]; ok {
		t.Fatalf("row of the deleted entry kept: %+v", r)
	}
	p.rewarmMu.Lock()
	target := p.rewarm[rewarmKey(ref)]
	n := len(p.rewarm)
	p.rewarmMu.Unlock()
	if n != 1 || target == nil || target.oldInfoHash != "h1" || target.oldKey != "h1:e02.mkv" {
		t.Fatalf("rewarm = %d targets, %+v; want episode 2 queued away from h1", n, target)
	}
	if r, ok := readinessRows(p)["other:x.mkv"]; !ok || !r.Clean {
		t.Fatalf("another release's row = %+v, %v; want it left clean", r, ok)
	}
	time.Sleep(500 * time.Millisecond) // sends are asynchronous
	if msgs := got.list(); len(msgs) != 0 {
		t.Fatalf("notifications = %q, want none", msgs)
	}
}
