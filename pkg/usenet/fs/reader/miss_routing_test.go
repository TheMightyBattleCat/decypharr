package reader

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"
)

// recordN records n served articles that "a" lacked (or had) and "b" served.
func recordN(r *missRouter, n int, aLacked bool) (changes []missChange) {
	for range n {
		if aLacked {
			changes = append(changes, r.record([]string{"a"}, "b")...)
		} else {
			changes = append(changes, r.record(nil, "a")...)
		}
	}
	return changes
}

func TestMissRouterThresholds(t *testing.T) {
	var r missRouter
	if ch := recordN(&r, missMinAnswers-1, true); len(ch) != 0 || r.lateHosts(false) != nil {
		t.Fatalf("judged on %d answers: %v", missMinAnswers-1, ch)
	}
	ch := recordN(&r, 1, true)
	if len(ch) != 1 || ch[0] != (missChange{host: "a", late: true, missed: 8, of: 8}) {
		t.Fatalf("changes = %+v, want a late with 8 of 8 missing", ch)
	}
	if got := r.lateHosts(false); !slices.Equal(got, []string{"a"}) {
		t.Fatalf("late = %v, want [a]", got)
	}
	// Eight articles it has fill the window to 8 missing of 16; each further
	// one drops a miss. Under 25% is three of 16.
	if ch := recordN(&r, 8+4, false); len(ch) != 0 {
		t.Fatalf("back in place with 4 of 16 missing: %+v", ch)
	}
	ch = recordN(&r, 1, false)
	if len(ch) != 1 || ch[0] != (missChange{host: "a", missed: 3, of: 16}) {
		t.Fatalf("changes = %+v, want a back with 3 of 16 missing", ch)
	}
	if got := r.lateHosts(false); got != nil {
		t.Fatalf("late = %v after recovery, want none", got)
	}
}

// A provider lacking the odd article keeps its place.
func TestMissRouterFewMisses(t *testing.T) {
	var r missRouter
	for i := range 200 {
		if ch := recordN(&r, 1, i%3 == 0); len(ch) != 0 {
			t.Fatalf("article %d: %+v with a third missing", i, ch)
		}
	}
}

// One provider heard twice for one article counts once, and one that failed
// and then served it counts as having it.
func TestMissRouterOneAnswerPerArticle(t *testing.T) {
	var r missRouter
	r.record([]string{"a", "a", "b"}, "b")
	if a := r.hosts["a"]; a.n != 1 || a.missed != 1 {
		t.Errorf("a = %+v, want one miss", *a)
	}
	if b := r.hosts["b"]; b.n != 1 || b.missed != 0 {
		t.Errorf("b = %+v, want one served article", *b)
	}
}

// While a provider is asked late, an article it serves because the ones before
// it lacked it does not bring it back; one it was asked for first counts.
func TestMissRouterLateCountsOnlyFirstAsked(t *testing.T) {
	var r missRouter
	recordN(&r, missWindow, true)
	for i := range 4 * missWindow {
		if ch := r.record([]string{"b"}, "a"); slices.ContainsFunc(ch, func(c missChange) bool { return c.host == "a" }) {
			t.Fatalf("article %d the others lacked moved a: %+v", i, ch)
		}
	}
	if got := r.hosts["a"].missed; got != 1<<missWindow-1 {
		t.Fatalf("a's answers = %016b, want all missing still", got)
	}
	recordN(&r, missWindow, false)
	if slices.Contains(r.lateHosts(false), "a") {
		t.Fatal("a still late after serving a window of articles it was asked for first")
	}
}

// One retestable fetch in missRetestEvery uses the normal order; fetches a
// viewer waits on never do.
func TestMissRouterRetest(t *testing.T) {
	var r missRouter
	recordN(&r, missMinAnswers, true)
	normal := 0
	for range 3 * missRetestEvery {
		if r.lateHosts(true) == nil {
			normal++
		}
		if r.lateHosts(false) == nil {
			t.Fatal("a fetch that may not retest got the normal order")
		}
	}
	if normal != 3 {
		t.Fatalf("%d of %d fetches used the normal order, want 3", normal, 3*missRetestEvery)
	}
}

// missFile is a file of parts articles over two servers: the first in the
// order lacks those lacks reports, the second lacks none.
func missFile(t *testing.T, parts int, lacks func(part int) bool) (sf *SegmentFetcher, p1, p2 *bodyServer, id func(int) string) {
	t.Helper()
	id = func(part int) string { return fmt.Sprintf("miss-%d@test", part) }
	has1, has2 := map[string]string{}, map[string]string{}
	segs := make([]SegmentMeta, parts)
	for i := range parts {
		wire := yencPartWire("miss.bin", 1000, i+1, parts, i*1000+1, parts*1000)
		has2[id(i)] = wire
		if !lacks(i) {
			has1[id(i)] = wire
		}
		segs[i] = SegmentMeta{MessageID: "<" + id(i) + ">", Number: i + 1, Bytes: 1000,
			StartOffset: int64(i) * 1000, EndOffset: int64(i)*1000 + 999}
	}
	p1, p2 = serveBodies(t, has1), serveBodies(t, has2)
	sf, _ = identityFetcher(t, segs, p1.port, p2.port)
	return sf, p1, p2, id
}

// A first provider that lacks a file's articles stops being asked for each of
// them, and gets its place back once retests find it has the rest.
func TestMissingProviderAskedLateForTheFile(t *testing.T) {
	const gone = 40 // the first provider lacks these, and has the rest
	const parts = gone + 16*missRetestEvery
	sf, p1, _, id := missFile(t, parts, func(i int) bool { return i < gone })
	for i := range parts {
		if err := fetchSeg(t, sf, i); err != nil {
			t.Fatalf("segment %d: %v", i, err)
		}
	}
	asked := func(from, to int) (n int) {
		for i := from; i < to; i++ {
			n += p1.count(id(i))
		}
		return n
	}
	if got := asked(0, missMinAnswers); got != missMinAnswers {
		t.Errorf("first provider asked for %d of the first %d articles, want all", got, missMinAnswers)
	}
	if got := asked(missMinAnswers, gone); got != 1 {
		t.Errorf("first provider asked for %d of the next %d articles, want 1 (the retest)", got, gone-missMinAnswers)
	}
	if got := asked(parts-8, parts); got != 8 {
		t.Errorf("first provider asked for %d of the last 8 articles, want all: it has them again", got)
	}
}

// Playback reads skip the late provider like any other, and never retest it.
func TestPlaybackReadsNeverRetest(t *testing.T) {
	const parts = missMinAnswers + 2*missRetestEvery
	sf, p1, _, id := missFile(t, parts, func(int) bool { return true })
	for i := range parts {
		ctx, cancel := context.WithTimeout(ContextForPlayback(context.Background()), 10*time.Second)
		err := sf.Fetch(ctx, i)
		cancel()
		if err != nil {
			t.Fatalf("segment %d: %v", i, err)
		}
		if got := p1.count(id(i)); i >= missMinAnswers && got != 0 {
			t.Fatalf("segment %d: the provider that lacks the file was asked %d times", i, got)
		}
	}
}

// Articles gone everywhere say nothing about the order.
func TestArticlesGoneEverywhereAreNotCounted(t *testing.T) {
	segs := make([]SegmentMeta, 2*missMinAnswers)
	for i := range segs {
		segs[i] = SegmentMeta{MessageID: fmt.Sprintf("<gone-%d@test>", i), Number: i + 1, Bytes: 1000,
			StartOffset: int64(i) * 1000, EndOffset: int64(i)*1000 + 999}
	}
	p1, p2 := serveBodies(t, nil), serveBodies(t, nil)
	sf, _ := identityFetcher(t, segs, p1.port, p2.port)
	for i := range segs {
		_ = fetchSeg(t, sf, i)
		id := fmt.Sprintf("gone-%d@test", i)
		if p1.count(id) == 0 || p2.count(id) == 0 {
			t.Fatalf("segment %d: asked P1 %d and P2 %d times, want both asked", i, p1.count(id), p2.count(id))
		}
	}
	if late := sf.misses.lateHosts(false); late != nil {
		t.Fatalf("late = %v, want none", late)
	}
}
