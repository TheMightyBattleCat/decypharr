//go:build linux

package buffer

import (
	"bytes"
	"os"
	"testing"
)

// writeFlushed writes segments [0, n) and flushes them, so every byte is in
// the disk file, and returns the buffer and the file's path.
func writeFlushed(t *testing.T, n int, total int64) (*Buffer, string) {
	t.Helper()
	b, _, path := newTestBuffer(t, 16<<20, total)
	if b.punchAlign <= 0 {
		t.Skip("the file system's block size cannot be read here")
	}
	for i := range n {
		if _, err := b.WriteAt(segData(i), int64(i)*segSize); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Flush(); err != nil {
		t.Fatal(err)
	}
	if allocated(t, path) == 0 {
		t.Fatal("precondition: the flushed data should occupy the file")
	}
	return b, path
}

// segmentOnDisk reports whether segment i is intact in the disk file itself,
// past any copy the buffer still holds in RAM.
func segmentOnDisk(t *testing.T, path string, i int) bool {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lo := i * segSize
	return len(raw) >= lo+segSize && bytes.Equal(raw[lo:lo+segSize], segData(i))
}

// Discarding every byte up to the end of the data leaves nothing allocated.
// A punch frees only whole file-system blocks and zeroes a partial one, so
// the block holding the last byte stayed allocated after a full discard.
func TestDiscardToTheEndFreesTheLastPartialBlock(t *testing.T) {
	const total = 3 * segSize
	b, path := writeFlushed(t, 3, total)
	if total%b.punchAlign == 0 {
		t.Skipf("the data ends on a block boundary (block size %d)", b.punchAlign)
	}
	if err := b.Discard(0, total); err != nil {
		t.Fatal(err)
	}
	if n := allocated(t, path); n != 0 {
		t.Fatalf("file still has %d bytes allocated after discarding all of it", n)
	}
}

// A discard that ends inside a block short of the end of the data leaves the
// rest of that block alone: it holds the next segment's first bytes.
func TestDiscardShortOfTheEndKeepsTheNextSegment(t *testing.T) {
	const total = 3 * segSize
	b, path := writeFlushed(t, 3, total)
	if (2*segSize)%b.punchAlign == 0 {
		t.Skipf("the discard ends on a block boundary (block size %d)", b.punchAlign)
	}
	if err := b.Discard(0, 2*segSize); err != nil {
		t.Fatal(err)
	}
	if !segmentOnDisk(t, path, 2) {
		t.Fatal("the discard of segments 0-1 damaged segment 2 in the disk file")
	}
}

// Data written past TotalSize (a size that was only an estimate) is still
// data: a discard that reaches TotalSize does not punch into it.
func TestDiscardToTotalSizeKeepsDataWrittenPastIt(t *testing.T) {
	const total = 2 * segSize
	b, path := writeFlushed(t, 3, total)
	if total%b.punchAlign == 0 {
		t.Skipf("TotalSize is on a block boundary (block size %d)", b.punchAlign)
	}
	if err := b.Discard(0, total); err != nil {
		t.Fatal(err)
	}
	if !segmentOnDisk(t, path, 2) {
		t.Fatal("the discard up to TotalSize damaged the segment written past it")
	}
}
