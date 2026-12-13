package backup

import "testing"

// Only the leftovers the importer dropped may be missing from a store; a
// record lost beyond them is a mismatch, with or without drops.
func TestStoreMismatchAllowsOnlyTheDroppedLeftovers(t *testing.T) {
	for _, c := range []struct {
		name                        string
		snapshot, restored, dropped int
		want                        string
	}{
		{"all kept", 3, 3, 0, ""},
		{"only leftovers dropped", 4, 2, 2, ""},
		{"lost beside drops", 4, 1, 2, "health records: 1 of 4 kept, 2 expected after dropping 2 leftovers"},
		{"lost with no drops", 3, 2, 0, "health records: 2 of 3 kept"},
		{"more than expected", 3, 3, 1, "health records: 3 of 3 kept, 2 expected after dropping 1 leftovers"},
	} {
		if got := storeMismatch("health records", c.snapshot, c.restored, c.dropped); got != c.want {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}
