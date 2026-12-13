package backup

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

var errStoreDown = errors.New("store is closed")

// closableLookup is fakeLookup over a database that can stop answering.
type closableLookup struct {
	fakeLookup
	closed *bool
}

func (l closableLookup) EntryExists(e string) (bool, error) {
	if *l.closed {
		return false, errStoreDown
	}
	return l.fakeLookup.EntryExists(e)
}

func (l closableLookup) FileInEntry(e, f string) (bool, error) {
	if *l.closed {
		return false, errStoreDown
	}
	return l.fakeLookup.FileInEntry(e, f)
}

// A check that cannot read the database is refused: it records nothing,
// notifies nobody, and no cleanup removes a link because of it.
func TestLinksCheckRefusedWhenDatabaseUnreadable(t *testing.T) {
	e, te := cleanupService(t)
	te.cfg.PreAction.Enabled = false
	te.cfg.LinkCheck.DroppedPercent = 10
	closed := false
	te.svc.deps.Lookup = closableLookup{fakeLookup: e.lk, closed: &closed}
	ctx := context.Background()

	if _, err := te.svc.LinksCheck(ctx); err != nil {
		t.Fatal(err)
	}
	before, _ := te.svc.LinksStatus(ctx)
	// A deleted entry is still entry_gone while the database answers.
	plan, err := te.svc.PlanLinksCleanup(ctx, LinksCleanupPlanRequest{})
	if err != nil || plan.Total != 2 {
		t.Fatalf("plan = %+v, %v", plan, err)
	}
	if !slices.ContainsFunc(plan.Groups, func(g CleanupGroup) bool { return g.State == LinkEntryGone }) {
		t.Fatalf("the removed entry's link is not entry_gone: %+v", plan.Groups)
	}
	events := len(te.events())

	closed = true
	_, err = te.svc.LinksCheck(ctx)
	if !errors.Is(err, ErrDatabaseUnreadable) || !errors.Is(err, errStoreDown) {
		t.Fatalf("check over a closed database: err = %v", err)
	}
	after, _ := te.svc.LinksStatus(ctx)
	if len(after.Trend) != len(before.Trend) {
		t.Errorf("the refused check was recorded: trend %d -> %d", len(before.Trend), len(after.Trend))
	}
	if got := te.events(); len(got) != events {
		t.Errorf("the refused check notified: %v", got[events:])
	}
	next, err := te.svc.PlanLinksCleanup(ctx, LinksCleanupPlanRequest{})
	if err != nil || next.Total != 2 {
		t.Errorf("plan after the refused check = %+v, %v; want the last good check's 2", next, err)
	}

	res, err := te.svc.ApplyLinksCleanup(ctx, LinksCleanupApplyRequest{PlanID: plan.PlanID, Groups: cleanupKeys(plan)})
	if err != nil || res.Removed != 0 || res.Failed != 1 || len(res.Errors) != 1 ||
		!strings.Contains(res.Errors[0], "database not readable") {
		t.Errorf("apply over a closed database = %+v, %v", res, err)
	}
	for _, n := range []string{"S01E02.mkv", "S01E03.mkv"} {
		if _, err := os.Lstat(filepath.Join(e.tv, "Show", n)); err != nil {
			t.Errorf("%s removed while the database was unreadable", n)
		}
	}
}

// With no earlier check, the first plan runs one and must pass its error on.
func TestFirstCleanupPlanRefusedWhenDatabaseUnreadable(t *testing.T) {
	e, te := cleanupService(t)
	closed := true
	te.svc.deps.Lookup = closableLookup{fakeLookup: e.lk, closed: &closed}
	plan, err := te.svc.PlanLinksCleanup(context.Background(), LinksCleanupPlanRequest{})
	if !errors.Is(err, ErrDatabaseUnreadable) || plan.Total != 0 {
		t.Fatalf("plan = %+v, %v", plan, err)
	}
}

// A restore plan built without the database creates and retargets nothing.
func TestLinkPlanOverUnreadableDatabaseActsOnNothing(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	e := newLinkEnv(t)
	m, _ := e.manifest(t)
	missing := filepath.Join(e.tv, "Show", "S01E01.mkv")
	if err := os.Remove(missing); err != nil {
		t.Fatal(err)
	}
	var rows []LinkRow
	for _, r := range m.Rows {
		if r.State != LinkExternal {
			rows = append(rows, r)
		}
	}
	closed := true
	plan := BuildLinkPlan(LinkPlanInput{FS: e.fs, Lookup: closableLookup{fakeLookup: e.lk, closed: &closed},
		MountRoot: "/mnt/other", Rows: rows})
	for _, row := range plan.Rows {
		if row.Class != PlanConflict || !strings.Contains(row.Note, "database not readable") {
			t.Errorf("%s: class %s, note %q", row.Path, row.Class, row.Note)
		}
	}
	res := ApplyLinkPlan(context.Background(), e.fs, plan, LinkApplyOptions{Retarget: true, Dangling: true})
	if res.Created != 0 || res.Retarget != 0 {
		t.Errorf("apply = %+v", res)
	}
	if _, err := os.Lstat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a link was created: %v", err)
	}
}
