package backup

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"
)

// undecodableLookup is fakeLookup where some item records are read but
// cannot be decoded, as the manager's lookup reports them.
type undecodableLookup struct {
	fakeLookup
	broken map[string]bool
}

func (l undecodableLookup) EntryExists(e string) (bool, error) {
	if l.broken[e] {
		return false, fmt.Errorf("item %s: %w", e, proto.Error)
	}
	return l.fakeLookup.EntryExists(e)
}

func (l undecodableLookup) FileInEntry(e, f string) (bool, error) {
	if l.broken[e] {
		return false, fmt.Errorf("item %s: %w", e, proto.Error)
	}
	return l.fakeLookup.FileInEntry(e, f)
}

// One undecodable item record leaves out only its own link: the snapshot
// completes, counts it, and keeps every other link. A store that cannot be
// read still fails the run.
func TestSnapshotSkipsALinkWhoseItemRecordCannotBeDecoded(t *testing.T) {
	e, te := cleanupService(t)
	broken := filepath.Join(e.tv, "Show", "S01E05.mkv")
	mustLink(t, e.mount+"/__all__/Broken/z.mkv", broken)
	te.svc.deps.Lookup = undecodableLookup{fakeLookup: e.lk, broken: map[string]bool{"Broken": true}}
	ctx := context.Background()

	if _, err := te.svc.RunJob(ctx, "quick"); err != nil {
		t.Fatal(err)
	}
	te.waitIdle()
	list := te.snapshots()
	if len(list) != 1 {
		st, _ := te.svc.Status(ctx)
		t.Fatalf("snapshots = %d, want 1; jobs %+v", len(list), st.Jobs)
	}
	snap, err := te.repo.ReadSnapshot(ctx, list[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	if snap.Result != ResultOK {
		t.Errorf("result = %q, want ok", snap.Result)
	}
	links := snap.Components[ComponentLinks]
	if links.Undecodable != 1 || !slices.Equal(links.UndecodableRecords, []string{"Broken"}) {
		t.Errorf("links undecodable = %d %v, want 1 [Broken]", links.Undecodable, links.UndecodableRecords)
	}
	if links.Rows != 3 {
		t.Errorf("links rows = %d, want the other 3", links.Rows)
	}
	m, err := te.svc.currentManifest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"S01E01.mkv", "S01E02.mkv", "S01E03.mkv"} {
		if rowByName(m, n).Path == "" {
			t.Errorf("%s was not captured", n)
		}
	}
	if r := rowByName(m, "S01E05.mkv"); r.Path != "" {
		t.Errorf("the undecodable record's link was captured as %s", r.State)
	}
	if len(m.Undecodable) != 1 || m.Undecodable[0].Path != broken || m.Undecodable[0].Entry != "Broken" {
		t.Errorf("manifest undecodable = %+v", m.Undecodable)
	}
	if st, _ := te.svc.LinksStatus(ctx); st.Undecodable != 1 || !slices.Equal(st.UndecodableRecords, []string{"Broken"}) {
		t.Errorf("links status undecodable = %d %v, want 1 [Broken]", st.Undecodable, st.UndecodableRecords)
	}

	closed := true
	te.svc.deps.Lookup = closableLookup{fakeLookup: e.lk, closed: &closed}
	te.tick()
	if _, err := te.svc.RunJob(ctx, "quick"); err != nil {
		t.Fatal(err)
	}
	te.waitIdle()
	if got := len(te.snapshots()); got != 1 {
		t.Errorf("a run over an unreadable store wrote a snapshot: %d", got)
	}
	st, _ := te.svc.Status(ctx)
	failed := false
	for _, j := range st.Jobs {
		if j.Name == "quick" && strings.Contains(j.LastError, "database not readable") {
			failed = true
		}
	}
	if !failed {
		t.Errorf("a run over an unreadable store did not fail: %+v", st.Jobs)
	}
}

// A cleanup apply keeps a link whose item record cannot be decoded and goes
// on to remove the others.
func TestCleanupKeepsALinkWhoseItemRecordCannotBeDecoded(t *testing.T) {
	e, te := cleanupService(t)
	te.cfg.PreAction.Enabled = false
	ctx := context.Background()
	plan, err := te.svc.PlanLinksCleanup(ctx, LinksCleanupPlanRequest{})
	if err != nil || plan.Total != 2 {
		t.Fatalf("plan = %+v, %v", plan, err)
	}
	// S01E02 points at EntryB, S01E03 at the removed entry.
	te.svc.deps.Lookup = undecodableLookup{fakeLookup: e.lk, broken: map[string]bool{"EntryB": true}}

	res, err := te.svc.ApplyLinksCleanup(ctx, LinksCleanupApplyRequest{PlanID: plan.PlanID, Groups: cleanupKeys(plan)})
	if err != nil {
		t.Fatal(err)
	}
	if res.Removed != 1 || res.Failed != 0 || res.Undecodable != 1 || len(res.Errors) != 1 ||
		!strings.Contains(res.Errors[0], "cannot be decoded") {
		t.Errorf("apply = %+v", res)
	}
	if _, err := os.Lstat(filepath.Join(e.tv, "Show", "S01E02.mkv")); err != nil {
		t.Errorf("the undecodable record's link was removed: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(e.tv, "Show", "S01E03.mkv")); !os.IsNotExist(err) {
		t.Errorf("the entry_gone link was kept: %v", err)
	}
}
