package nntp

// A message ID stored before NZB IDs were cleaned can hold a space, a tab or
// another control character. Sent as is it goes out as two arguments: a
// server answers 501, which failover reads as the provider refusing commands
// (its idle connections flushed, a dial cooldown), or echoes part of it,
// which reads as a reply out of step and closes the connection. These tests
// cover the guard that refuses such an ID before writing anything, on every
// provider alike, without charging the provider.

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

var unsendableMessageIDs = []struct{ name, id string }{
	{"fuzz seed with an inner space", "0> 0"},
	{"inner space", "a b@test"},
	{"tab", "a\tb@test"},
	{"DEL", "a\x7fb@test"},
	{"control byte", "a\x01b@test"},
	{"line break", "a@test>\r\nDATE"},
	{"UTF-8 byte pair", "a\xc3\xa9b@test"},
	{"byte that is not UTF-8", "a\xffb@test"},
}

// A strict server and a client on one provider with one connection, so a
// refused ID that cost a connection or a cooldown shows.
func strictOneConnClient(t *testing.T) (*fakeNNTP, *Client) {
	t.Helper()
	s := startFakeNNTP(t, 0, "gone@test")
	s.strictArgs = true
	s.bodies = map[string]string{"a@test": "plain body\r\n"}
	return s, oneConnClient(t, s)
}

func assertProviderUncharged(t *testing.T, s *fakeNNTP, c *Client) {
	t.Helper()
	if n := s.spacedArgs.Load(); n != 0 {
		t.Errorf("server received %d command(s) holding the unsendable ID", n)
	}
	if n := s.dates.Load(); n != 0 {
		t.Errorf("server saw %d DATE commands: an injected line was sent", n)
	}
	if n := s.accepts.Load(); n != 1 {
		t.Errorf("server accepted %d connections, want 1: a refused ID costs no connection", n)
	}
	if ok, why := c.CanServe(context.Background()); !ok {
		t.Errorf("provider cannot serve after a refused ID (%s): it was charged with a refusal", why)
	}
}

func TestStatRefusesUnsendableMessageID(t *testing.T) {
	for _, tc := range unsendableMessageIDs {
		t.Run(tc.name, func(t *testing.T) {
			s, c := strictOneConnClient(t)
			ctx := context.Background()

			_, _, err := c.Stat(ctx, tc.id)
			if !errors.Is(err, errBadCommandArg) {
				t.Fatalf("STAT %q: err = %v, want errBadCommandArg", tc.id, err)
			}
			if IsArticleNotFoundError(err) {
				t.Fatalf("refused ID read as a 430 by the client: %v", err)
			}

			if _, _, err := c.Stat(ctx, "gone@test"); !IsArticleNotFoundError(err) {
				t.Fatalf("STAT gone@test (missing) after the refused ID: err = %v, want a 430", err)
			}
			if _, echoed, err := c.Stat(ctx, "a@test"); err != nil {
				t.Fatalf("STAT a@test (present) after the refused ID: echoed %q, err = %v", echoed, err)
			}
			if n := s.stats.Load(); n != 2 {
				t.Errorf("server saw %d STAT commands, want 2 (the refused one never sent)", n)
			}
			assertProviderUncharged(t, s, c)
		})
	}
}

func TestBodyRefusesUnsendableMessageID(t *testing.T) {
	for _, tc := range unsendableMessageIDs {
		t.Run(tc.name, func(t *testing.T) {
			s, c := strictOneConnClient(t)
			ctx := context.Background()

			calls := 0
			err := c.ExecuteWithFailover(ctx, func(conn *Connection) error {
				calls++
				_, err := conn.GetBody(tc.id)
				return err
			})
			if !errors.Is(err, errBadCommandArg) {
				t.Fatalf("BODY %q: err = %v, want errBadCommandArg", tc.id, err)
			}
			if calls != 1 {
				t.Errorf("failover ran the fetch %d times, want 1: nothing was asked, so nothing to retry", calls)
			}

			var got []byte
			if err := c.ExecuteWithFailover(ctx, func(conn *Connection) error {
				var err error
				got, err = conn.GetBody("a@test")
				return err
			}); err != nil {
				t.Fatalf("BODY a@test after the refused ID: %v", err)
			}
			if string(got) != "plain body" && string(got) != "plain body\r\n" && string(got) != "plain body\n" {
				t.Errorf("BODY a@test read %q", got)
			}
			if n := s.bodyReqs.Load(); n != 1 {
				t.Errorf("server saw %d BODY commands, want 1", n)
			}
			assertProviderUncharged(t, s, c)
		})
	}
}

// A pipelined window holding one unsendable ID is refused whole before
// anything is buffered: a refusal from writeCommandArg part way would leave
// the STATs before it to go out ahead of the next command.
func TestStatBatchRefusesUnsendableMessageIDBeforeWriting(t *testing.T) {
	for _, tc := range unsendableMessageIDs {
		t.Run(tc.name, func(t *testing.T) {
			c, server := newBodyTestConn(t)
			got := make(chan int, 1)
			go func() {
				buf := make([]byte, 4096)
				n, _ := server.Read(buf)
				got <- n
			}()
			type out struct {
				results []StatResult
				err     error
			}
			done := make(chan out, 1)
			go func() {
				r, _, err := c.StatBatch([]string{"ok@test", tc.id, "next@test"})
				done <- out{r, err}
			}()
			var res out
			select {
			case res = <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("StatBatch wrote the window and waited for replies")
			}
			if !errors.Is(res.err, errBadCommandArg) {
				t.Fatalf("err = %v, want errBadCommandArg", res.err)
			}
			var connErr *Error
			if errors.As(res.err, &connErr) {
				t.Fatalf("err = %v is an *Error (type %v): read as a connection fault", res.err, connErr.Type)
			}
			if n := c.writer.Buffered(); n != 0 {
				t.Errorf("%d bytes left in the write buffer", n)
			}
			select {
			case n := <-got:
				t.Errorf("server received %d bytes", n)
			case <-time.After(100 * time.Millisecond):
			}
			if c.IsClosed() {
				t.Error("connection closed: nothing was written, it should stay usable")
			}
		})
	}
}

// Only message IDs are held to printable US-ASCII: a password holding a space
// still goes out (AUTHINFO PASS takes the rest of the line), and a plain
// message ID goes out as one line.
func TestOnlyMessageIDsRefuseWhiteSpace(t *testing.T) {
	for _, tc := range []struct {
		command, arg string
		refused      bool
	}{
		{"AUTHINFO PASS", "correct horse battery", false},
		{"AUTHINFO PASS", "pw\r\nDATE", true},
		{"STAT", "<part1of9.abc$def@news.example>", false},
		{"BODY", "<a b@test>", true},
		{"HEAD", "<a\tb@test>", true},
		{"ARTICLE", "<a\x7fb@test>", true},
		{"STAT", "<a\xc3\xa9b@test>", true},
		{"AUTHINFO PASS", "p\xc3\xa9ss", false},
	} {
		c, _ := newBodyTestConn(t)
		err := c.writeCommandArg(tc.command, tc.arg)
		if got := errors.Is(err, errBadCommandArg); got != tc.refused {
			t.Errorf("%s %q: err = %v, refused %v, want %v", tc.command, tc.arg, err, got, tc.refused)
		}
		want := 0
		if !tc.refused {
			want = len(tc.command) + 1 + len(tc.arg) + 2
		}
		if n := c.writer.Buffered(); n != want {
			t.Errorf("%s %q: %d bytes buffered, want %d", tc.command, tc.arg, n, want)
		}
	}
}

// A batch STAT (the sweep's availability check, the damage screen, PAR2
// recovery availability) holding one unsendable ID counts that ID as missing
// on every provider, asks no provider about it, and still checks every other
// ID: in a pipelined window it would otherwise fail that window, and the
// later windows of its chunk, as an error.
func TestBatchStatCountsUnsendableMessageIDAsMissing(t *testing.T) {
	for _, tc := range unsendableMessageIDs {
		t.Run(tc.name, func(t *testing.T) {
			s, c := strictOneConnClient(t)
			ids := make([]string, 2*statPipelineDepth+3)
			for i := range ids {
				ids[i] = fmt.Sprintf("seg%d@test", i)
			}
			const bad, gone = 3, statPipelineDepth + 2
			ids[bad] = tc.id
			ids[gone] = "gone@test"

			res, err := c.BatchStatComplete(context.Background(), ids)
			if err != nil {
				t.Fatalf("BatchStatComplete: %v", err)
			}
			if res.ErrorCount != 0 {
				t.Errorf("ErrorCount = %d, want 0: an unsendable ID is missing, not a failed check", res.ErrorCount)
			}
			if want := len(ids) - 2; res.FoundCount != want {
				t.Errorf("FoundCount = %d, want %d", res.FoundCount, want)
			}
			for i, r := range res.Results {
				switch i {
				case bad, gone:
					if r.Available || !IsArticleNotFoundError(r.Error) || IsPartialNotFound(r.Error) {
						t.Errorf("result %d (%q): available %v, err %v; want missing on every provider", i, r.MessageID, r.Available, r.Error)
					}
				default:
					if !r.Available {
						t.Errorf("result %d (%q) not available: %v", i, r.MessageID, r.Error)
					}
				}
			}
			if n := s.spacedArgs.Load(); n != 0 {
				t.Errorf("server received %d command(s) holding the unsendable ID", n)
			}
			if n, want := s.stats.Load(), int64(len(ids)-1); n != want {
				t.Errorf("server saw %d STATs, want %d (every ID but the unsendable one)", n, want)
			}
			if n := s.accepts.Load(); n != 1 {
				t.Errorf("server accepted %d connections, want 1", n)
			}
			if ok, why := c.CanServe(context.Background()); !ok {
				t.Errorf("provider cannot serve after the batch (%s)", why)
			}
		})
	}
}

func TestBadMessageIDAsNotFound(t *testing.T) {
	if err := BadMessageIDAsNotFound(nil); err != nil {
		t.Errorf("nil: got %v", err)
	}
	other := NewConnectionError(errors.New("reset"))
	if err := BadMessageIDAsNotFound(other); err != other {
		t.Errorf("connection error: got %v, want it unchanged", err)
	}
	err := BadMessageIDAsNotFound(fmt.Errorf("STAT %q: %w", "a b", errBadCommandArg))
	if !IsArticleNotFoundError(err) || IsPartialNotFound(err) {
		t.Errorf("refused ID: got %v, want a not-found every provider gave", err)
	}
}
