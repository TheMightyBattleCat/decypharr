package appendstore

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// writeTwoRecords saves two records, closes the store and returns the file
// size, which is where the next record would start.
func writeTwoRecords(t *testing.T, path string) int64 {
	t.Helper()
	s, err := Open(path, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for key, value := range map[string]string{"first": "first value", "second": "second value"} {
		if err := s.Put(key, []byte(value), nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

func appendBytes(t *testing.T, path string, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
}

// A file whose size grew while the data never reached the disk ends in
// zeros where the next record would start. Every record before them is
// whole: Open keeps them, cuts the zeros off and takes the next write.
func TestZeroTailIsDroppedLikeATornRecord(t *testing.T) {
	for _, n := range []int{4, 20, 64, 4096, 3 << 20} {
		path := filepath.Join(t.TempDir(), "store.db")
		size := writeTwoRecords(t, path)
		appendBytes(t, path, make([]byte, n))

		s, err := Open(path, Options{})
		if err != nil {
			t.Fatalf("%d zero bytes after the last record: Open: %v", n, err)
		}
		if s.Len() != 2 {
			t.Errorf("%d zero bytes: %d records after Open, want 2", n, s.Len())
		}
		for key, want := range map[string]string{"first": "first value", "second": "second value"} {
			if got, err := s.Get(key); err != nil || string(got) != want {
				t.Errorf("%d zero bytes: %s = %q, %v; want %q", n, key, got, err, want)
			}
		}
		if info, err := os.Stat(path); err != nil || info.Size() != size {
			t.Errorf("%d zero bytes: file is %v bytes after Open (err %v), want %d", n, info.Size(), err, size)
		}
		if err := s.Put("third", []byte("third value"), nil); err != nil {
			t.Fatalf("%d zero bytes: write after Open: %v", n, err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		again, err := Open(path, Options{})
		if err != nil {
			t.Fatalf("%d zero bytes: second Open: %v", n, err)
		}
		if got, err := again.Get("third"); err != nil || string(got) != "third value" || again.Len() != 3 {
			t.Errorf("%d zero bytes: after the second Open %d records, third = %q, %v", n, again.Len(), got, err)
		}
		_ = again.Close()
	}
}

// A zero length with anything but zeros after it is not an unwritten tail:
// Open still refuses it and leaves the file as it was.
func TestZeroLengthFollowedByDataStillRefuses(t *testing.T) {
	for _, tail := range [][]byte{
		append(make([]byte, 64), 1),
		append(make([]byte, 4), []byte("leftover")...),
	} {
		path := filepath.Join(t.TempDir(), "store.db")
		writeTwoRecords(t, path)
		appendBytes(t, path, tail)
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}

		s, err := Open(path, Options{})
		if err == nil {
			_ = s.Close()
			t.Fatalf("Open accepted a zero length followed by %q", tail[len(tail)-1:])
		}
		if !errors.Is(err, ErrCorruptedData) || !strings.Contains(err.Error(), "invalid record length 0") {
			t.Errorf("error %v, want ErrCorruptedData naming the zero length", err)
		}
		if after, err := os.ReadFile(path); err != nil || string(after) != string(before) {
			t.Errorf("the refused file was changed (err %v)", err)
		}
	}
}

// A store cut while its header was being created, with none of the header
// on the disk, holds no record: Open writes a fresh header and uses it.
func TestAllZeroShortHeaderIsRecreated(t *testing.T) {
	for _, n := range []int{1, 8, logHeaderSize - 1} {
		path := filepath.Join(t.TempDir(), "store.db")
		if err := os.WriteFile(path, make([]byte, n), 0o644); err != nil {
			t.Fatal(err)
		}

		s, err := Open(path, Options{})
		if err != nil {
			t.Fatalf("%d-byte zero header: Open: %v", n, err)
		}
		if s.Len() != 0 {
			t.Errorf("%d-byte zero header: %d records, want 0", n, s.Len())
		}
		if err := s.Put("key", []byte("value"), nil); err != nil {
			t.Fatalf("%d-byte zero header: write: %v", n, err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		again, err := Open(path, Options{})
		if err != nil {
			t.Fatalf("%d-byte zero header: second Open: %v", n, err)
		}
		if got, err := again.Get("key"); err != nil || string(got) != "value" {
			t.Errorf("%d-byte zero header: key = %q, %v after the second Open", n, got, err)
		}
		_ = again.Close()
	}
}

// A short header that is not all zeros is not a header that never landed:
// Open still refuses it.
func TestShortHeaderWithDataStillRefuses(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	if err := os.WriteFile(path, []byte("HYBR\x05\x00\x00"), 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path, Options{})
	if err == nil {
		_ = s.Close()
		t.Fatal("Open accepted a cut header")
	}
	if !errors.Is(err, ErrCorruptedData) {
		t.Errorf("error %v, want ErrCorruptedData", err)
	}
}

// Open reports what it dropped, so the caller can say writes were lost; a
// clean log reports nothing.
func TestOnZeroTailReportsWhatWasDropped(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.db")
	size := writeTwoRecords(t, path)
	var got []ZeroTailInfo
	options := Options{OnZeroTail: func(info ZeroTailInfo) { got = append(got, info) }}

	s, err := Open(path, options)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	if len(got) != 0 {
		t.Fatalf("clean log reported %v", got)
	}

	appendBytes(t, path, make([]byte, 100))
	s, err = Open(path, options)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	if want := (ZeroTailInfo{Path: path, Offset: size, Bytes: 100}); len(got) != 1 || got[0] != want {
		t.Fatalf("reported %v, want [%v]", got, want)
	}

	short := filepath.Join(t.TempDir(), "short.db")
	if err := os.WriteFile(short, make([]byte, 9), 0o644); err != nil {
		t.Fatal(err)
	}
	got = nil
	s, err = Open(short, options)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	if want := (ZeroTailInfo{Path: short, Offset: 0, Bytes: 9}); len(got) != 1 || got[0] != want {
		t.Fatalf("short header reported %v, want [%v]", got, want)
	}
}
