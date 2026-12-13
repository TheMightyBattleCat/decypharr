package reader

import "testing"

// When the overlay's records of a file's pads are removed, the reader drops
// every slot it holds as zero-fill, so the next read fetches the article
// again instead of serving the pad. Slots holding the article's bytes stay,
// a padded bit on a slot with nothing cached counts for nothing, and no
// dropped slot is marked patched (a records clear has no patch to serve).
func TestRefetchPaddedSegmentsDropsOnlyPads(t *testing.T) {
	sr := newScratchTestReader(t, 6)
	for i := range 5 {
		store(t, sr, i)
	}
	sr.fetcher.setPadded(1, true)
	sr.fetcher.setPadded(3, true)
	sr.fetcher.setPadded(5, true) // never fetched

	if n := sr.RefetchPaddedSegments(); n != 2 {
		t.Errorf("dropped %d slots, want 2", n)
	}
	want := map[int]SegmentState{
		0: StateOnDisk,
		1: StateEmpty,
		2: StateOnDisk,
		3: StateEmpty,
		4: StateOnDisk,
		5: StateEmpty,
	}
	for i, state := range want {
		if got := sr.cache.GetState(i); got != state {
			t.Errorf("segment %d: state %v, want %v", i, got, state)
		}
	}
	for _, i := range []int{1, 3} {
		if sr.fetcher.isPatched(i) {
			t.Errorf("segment %d marked patched by a records clear", i)
		}
	}
	if n := sr.RefetchPaddedSegments(); n != 0 {
		t.Errorf("second call dropped %d slots, want 0", n)
	}
}
