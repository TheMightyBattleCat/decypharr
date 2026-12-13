package parser

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/nntp"
)

// sevenZipWithHeaderCycles returns the AES fixture with its encrypted
// header's key derivation set to 2^cycles rounds and both CRCs recomputed,
// which any poster can write.
func sevenZipWithHeaderCycles(t *testing.T, cycles byte) []byte {
	t.Helper()
	data, err := os.ReadFile(aes7zFixture)
	if err != nil {
		t.Fatal(err)
	}
	idx := bytes.LastIndex(data, sevenZipAESMethod)
	if idx < 0 || data[idx+4] != 0x0a {
		t.Fatalf("precondition: the header's AES coder properties were not found")
	}
	p0 := idx + 5
	data[p0] = data[p0]&0xc0 | cycles&0x3f
	nextOff := int64(binary.LittleEndian.Uint64(data[12:20]))
	nextSize := int64(binary.LittleEndian.Uint64(data[20:28]))
	binary.LittleEndian.PutUint32(data[28:32], crc32.ChecksumIEEE(data[32+nextOff:32+nextOff+nextSize]))
	binary.LittleEndian.PutUint32(data[8:12], crc32.ChecksumIEEE(data[12:32]))
	return data
}

func TestSevenZipHeaderKDFCycles(t *testing.T) {
	for _, c := range []byte{19, 25, 40, 62} {
		data := sevenZipWithHeaderCycles(t, c)
		got, ok := sevenZipHeaderKDFCycles(bytes.NewReader(data), int64(len(data)))
		if !ok || got != int(c) {
			t.Errorf("cycles %d: got %d, %v", c, got, ok)
		}
	}
	// 0x3f is 7-Zip's "no hashing" form, which costs nothing.
	data := sevenZipWithHeaderCycles(t, 0x3f)
	if got, ok := sevenZipHeaderKDFCycles(bytes.NewReader(data), int64(len(data))); !ok || got != 0 {
		t.Errorf("no-hashing header: got %d, %v; want 0, true", got, ok)
	}
	// A header that is not encrypted has no cost to report.
	plain := append(append([]byte(nil), sevenZipSignature...), make([]byte, 26)...)
	next := []byte{0x01, 0x06, 0xf1, 0x07, 0x01, 0x01, 0x30}
	binary.LittleEndian.PutUint64(plain[20:28], uint64(len(next)))
	plain = append(plain, next...)
	if _, ok := sevenZipHeaderKDFCycles(bytes.NewReader(plain), int64(len(plain))); ok {
		t.Error("a plain header reported a key-derivation cost")
	}
}

// processSevenZipThroughNews posts archive as an NZB's only file, with the
// fixture's password in the NZB, and runs the real Parse and Process on it
// with a 3-second context. It fails the test if Process has not returned
// after within, so a stuck key derivation shows as a failure, not a hang.
func processSevenZipThroughNews(t *testing.T, archive []byte, within time.Duration) error {
	t.Helper()
	config.SetConfigPath(t.TempDir())
	cfg := config.Get()
	old := cfg.Usenet
	t.Cleanup(func() { cfg.Usenet = old })
	port := startNewsServer(t, map[string]newsArticle{"kdf1@x": {name: "Rel.7z", payload: archive}})
	cfg.Usenet = config.Usenet{
		Providers:      []config.UsenetProvider{{Host: "127.0.0.1", Port: port, MaxConnections: 2, Priority: 1}},
		MaxConnections: 2,
	}
	client, err := nntp.NewClient(cfg)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	nzbXML := fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?><nzb xmlns="http://www.newzbin.com/DTD/2003/nzb">`+
		`<head><meta type="password">password</meta></head>`+
		`<file poster="p" date="1" subject="[1/1] &quot;Rel.7z&quot; yEnc (1/1)"><groups><group>a.b.c</group></groups>`+
		`<segments><segment bytes="%d" number="1">kdf1@x</segment></segments></file></nzb>`, len(archive))

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	p := NewParser(client, 2, zerolog.Nop())
	nzb, groups, err := p.Parse(ctx, "Rel.nzb", []byte(nzbXML))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := p.Process(ctx, nzb, groups)
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(within):
		t.Fatalf("Process had not returned %v after start (its context ended after 3 s): the worker is deriving the header key", within)
		return nil
	}
}

// A 7z whose encrypted header asks for more key rounds than 7-Zip writes is
// refused before the library derives the key, with an error of its own (not
// a wrong password). 7-Zip's own 19 still opens with the NZB's password, and
// the 24 the parser allows is passed on to the library: the fixture was
// encrypted at 19, so at 24 the derived key is wrong and the header reads as
// a wrong password, which shows the derivation ran instead of the refusal.
func TestSevenZipHeaderKDFThroughProcess(t *testing.T) {
	for _, c := range []byte{40, 25} {
		t.Run(fmt.Sprintf("cycles %d refused", c), func(t *testing.T) {
			start := time.Now()
			err := processSevenZipThroughNews(t, sevenZipWithHeaderCycles(t, c), 10*time.Second)
			if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("asks for 2^%d key rounds; refused", c)) {
				t.Fatalf("Process: %v; want the key-rounds refusal", err)
			}
			if errors.Is(err, ErrArchivePassword) {
				t.Errorf("refusal reads as a wrong password: %v", err)
			}
			if d := time.Since(start); d > 2*time.Second {
				t.Errorf("refusal took %v; want it before any key derivation", d)
			}
		})
	}
	t.Run("cycles 19 opens", func(t *testing.T) {
		err := processSevenZipThroughNews(t, sevenZipWithHeaderCycles(t, 19), 30*time.Second)
		// The fixture's one entry is not a media file, so a listed archive
		// ends in the extension refusal; reaching it means the header opened.
		if err == nil || !strings.Contains(err.Error(), "extension") {
			t.Fatalf("Process: %v; want the header listed with the NZB's password", err)
		}
		if strings.Contains(err.Error(), "refused") || errors.Is(err, ErrArchivePassword) {
			t.Fatalf("Process: %v; want the header to open", err)
		}
	})
	t.Run("cycles 24 not refused", func(t *testing.T) {
		err := processSevenZipThroughNews(t, sevenZipWithHeaderCycles(t, 24), 30*time.Second)
		if err == nil || strings.Contains(err.Error(), "key rounds; refused") {
			t.Fatalf("Process: %v; want 2^24 passed to the library", err)
		}
		if !strings.Contains(err.Error(), ErrArchivePassword.Error()) {
			t.Fatalf("Process: %v; want the library's derivation to run and miss the key", err)
		}
	})
}
