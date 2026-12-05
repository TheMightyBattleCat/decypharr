package buffer

import (
	"bytes"
	"path/filepath"
	"testing"
)

func newPoolBuffer(t *testing.T, pool *Pool, name string, mem int64) *Buffer {
	t.Helper()
	b, err := pool.NewBuffer(Config{MemorySize: mem, DiskPath: filepath.Join(t.TempDir(), name), TotalSize: 64 * blockSize})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func writeBlocks(t *testing.T, b *Buffer, first, n int) {
	t.Helper()
	for i := first; i < first+n; i++ {
		if _, err := b.WriteAt(bytes.Repeat([]byte{byte(i + 1)}, blockSize), int64(i)*blockSize); err != nil {
			t.Fatal(err)
		}
	}
}

func discardBlocks(t *testing.T, b *Buffer, first, n int) {
	t.Helper()
	if err := b.Discard(int64(first)*blockSize, int64(n)*blockSize); err != nil {
		t.Fatal(err)
	}
}

// mappedBlocks counts what b really holds mapped: resident blocks plus the
// idle ones on its free list.
func mappedBlocks(b *Buffer) int {
	b.mu.RLock()
	resident := len(b.blocks)
	b.mu.RUnlock()
	b.alloc.mu.Lock()
	free := len(b.alloc.free)
	b.alloc.mu.Unlock()
	return resident + free
}

// A pool's budget bounds every block its buffers hold mapped, the idle ones
// kept on free lists for reuse included, and the pool reports that total.
// Here buffer A fills the budget and releases it all, so its blocks sit on
// its free list; buffer B then fills the budget. B must still cache in RAM
// (A's idle blocks give way, nothing goes to disk), and the two together
// must not hold more than the budget mapped.
func TestPoolBudgetCountsFreeListBlocks(t *testing.T) {
	const budgetBlocks = 8
	pool := NewPool(PoolConfig{Name: "test", MemoryBudget: budgetBlocks * blockSize})
	t.Cleanup(func() { _ = pool.Close() })
	a := newPoolBuffer(t, pool, "a", 16*blockSize)
	b := newPoolBuffer(t, pool, "b", 16*blockSize)

	writeBlocks(t, a, 0, budgetBlocks)
	discardBlocks(t, a, 0, budgetBlocks)
	if got, want := pool.Stats().MemoryInUse, int64(mappedBlocks(a))*blockSize; mappedBlocks(a) == 0 || got != want {
		t.Fatalf("A holds %d blocks mapped on its free list; pool reports %d bytes in use, want %d", mappedBlocks(a), got, want)
	}

	writeBlocks(t, b, 0, budgetBlocks)
	total := mappedBlocks(a) + mappedBlocks(b)
	if total > budgetBlocks+1 {
		t.Fatalf("A and B hold %d blocks mapped against a budget of %d (one block of overshoot allowed)", total, budgetBlocks)
	}
	if got := pool.Stats().MemoryInUse; got != int64(total)*blockSize {
		t.Fatalf("pool reports %d bytes in use, buffers hold %d blocks mapped", got, total)
	}
	if st := b.Stats(); st.BlocksInRAM != budgetBlocks {
		t.Fatalf("B has %d blocks in RAM, want %d: A's idle free list kept it from caching", st.BlocksInRAM, budgetBlocks)
	}
	if ps := pool.Stats(); ps.WriteThroughBytes != 0 || ps.FlushedBytes != 0 {
		t.Fatalf("wrote through %d and flushed %d bytes; idle blocks must give way before anything goes to disk", ps.WriteThroughBytes, ps.FlushedBytes)
	}
}

// A buffer at the pool budget whose own free list has a block takes that
// block: it is already counted, so the write stays in RAM rather than going
// through to disk or evicting a resident block.
func TestOwnFreeListBlockIsRoomAtBudget(t *testing.T) {
	const budgetBlocks = 4
	pool := NewPool(PoolConfig{Name: "test", MemoryBudget: budgetBlocks * blockSize})
	t.Cleanup(func() { _ = pool.Close() })
	a := newPoolBuffer(t, pool, "a", 16*blockSize)

	writeBlocks(t, a, 0, budgetBlocks)
	discardBlocks(t, a, 0, 2)
	writeBlocks(t, a, budgetBlocks, 2)

	if st := a.Stats(); st.BlocksInRAM != budgetBlocks {
		t.Fatalf("%d blocks in RAM, want %d", st.BlocksInRAM, budgetBlocks)
	}
	ps := pool.Stats()
	if ps.WriteThroughBytes != 0 || ps.FlushedBytes != 0 {
		t.Fatalf("wrote through %d and flushed %d bytes; the free-list blocks were room", ps.WriteThroughBytes, ps.FlushedBytes)
	}
	if ps.MemoryInUse != budgetBlocks*blockSize || ps.FreeListBlocks != 0 {
		t.Fatalf("pool reports %d bytes in use and %d free-list blocks, want %d and 0", ps.MemoryInUse, ps.FreeListBlocks, budgetBlocks*blockSize)
	}
}

// The pool's stats split out the free-list part of its memory, and Close
// returns all of it.
func TestPoolStatsReportFreeList(t *testing.T) {
	pool := NewPool(PoolConfig{Name: "test"})
	t.Cleanup(func() { _ = pool.Close() })
	a := newPoolBuffer(t, pool, "a", 16*blockSize)

	writeBlocks(t, a, 0, 5)
	discardBlocks(t, a, 0, 3)
	ps := pool.Stats()
	if ps.FreeListBlocks != 3 || ps.FreeListBytes != 3*blockSize || ps.MemoryInUse != 5*blockSize {
		t.Fatalf("free list %d blocks / %d bytes, in use %d; want 3 / %d, %d", ps.FreeListBlocks, ps.FreeListBytes, ps.MemoryInUse, 3*blockSize, 5*blockSize)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if ps := pool.Stats(); ps.MemoryInUse != 0 || ps.FreeListBytes != 0 {
		t.Fatalf("after Close the pool still accounts %d bytes (%d on free lists)", ps.MemoryInUse, ps.FreeListBytes)
	}
}
