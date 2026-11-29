package nntp

// A provider whose turn ended on a busy reply (400, 503), a reply out of
// step with the command (a 500 to STAT/BODY) or a hang-up gave no answer
// about the article. A 430 or a corrupt copy from another provider is then
// not an answer every provider gave: failover keeps it (playback pads on
// it) but marks it partial and names the provider, as it does for one it
// never asked.

import (
	"bufio"
	"bytes"
	"context"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
)

// hangUpNNTP greets 200 and closes the connection on every STAT or BODY.
type hangUpNNTP struct {
	ln net.Listener
	wg sync.WaitGroup
}

func startHangUpNNTP(t *testing.T) *hangUpNNTP {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &hangUpNNTP{ln: ln}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			s.wg.Add(1)
			go s.serve(conn)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return s
}

func (s *hangUpNNTP) port() int { return s.ln.Addr().(*net.TCPAddr).Port }

func (s *hangUpNNTP) serve(conn net.Conn) {
	defer s.wg.Done()
	defer func() { _ = conn.Close() }()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)
	_, _ = w.WriteString("200 fake ready\r\n")
	_ = w.Flush()
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		line = strings.TrimRight(line, "\r\n")
		switch {
		case strings.HasPrefix(line, "STAT "), strings.HasPrefix(line, "BODY "):
			return
		case line == "DATE":
			_, _ = w.WriteString("111 20261120120000\r\n")
		default:
			_, _ = w.WriteString("500 unknown\r\n")
		}
		_ = w.Flush()
	}
}

// silentProviderPort starts a provider that gives no answer the given way
// and returns its port.
func silentProviderPort(t *testing.T, how string) int {
	t.Helper()
	if how == "hang_up" {
		return startHangUpNNTP(t).port()
	}
	return startRefusingNNTP(t, how).port()
}

var noAnswerShapes = []string{
	"503 service temporarily unavailable",
	"400 too many connections",
	"500 command not recognized",
	"hang_up",
}

func TestFailoverNotFoundIsPartialWhenAProviderGaveNoAnswer(t *testing.T) {
	for _, how := range noAnswerShapes {
		for _, silentFirst := range []bool{true, false} {
			for _, retries := range []int{0, 2} {
				name := strings.Fields(how)[0]
				if silentFirst {
					name += "_then_430"
				} else {
					name += "_after_430"
				}
				name += "_retries_" + string(rune('0'+retries))
				t.Run(name, func(t *testing.T) {
					gone := startFakeNNTP(t, 0, "gone@test")
					skipUnlessLocalhostReaches(t, gone.port())
					ps := config.UsenetProvider{Host: "127.0.0.1", Port: silentProviderPort(t, how), MaxConnections: 2, Priority: 2}
					pg := config.UsenetProvider{Host: "localhost", Port: gone.port(), MaxConnections: 2, Priority: 1}
					if silentFirst {
						ps.Priority, pg.Priority = 1, 2
					}
					c := newStatTestClient(t, []config.UsenetProvider{ps, pg}, 0)
					c.retries = retries

					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					_, _, err := c.Stat(ctx, "gone@test")
					if !IsArticleNotFoundError(err) {
						t.Fatalf("err = %v, want a 430 (playback pads on it)", err)
					}
					if !IsPartialNotFound(err) {
						t.Fatalf("err = %v is a complete 430 although %s gave no answer (%s)", err, ps.Host, how)
					}
					if got := UnaskedProviders(err); !slices.Equal(got, []string{ps.Host}) {
						t.Errorf("unasked = %v, want [%s]", got, ps.Host)
					}
				})
			}
		}
	}
}

// Control: a provider that gave no answer is covered by a 430 from a
// provider on its backbone.
func TestFailoverNotFoundIsCompleteWhenTheSilentProvidersBackboneAnswered(t *testing.T) {
	for _, how := range noAnswerShapes {
		t.Run(strings.Fields(how)[0], func(t *testing.T) {
			gone := startFakeNNTP(t, 0, "gone@test")
			skipUnlessLocalhostReaches(t, gone.port())
			c := newStatTestClient(t, []config.UsenetProvider{
				{Host: "127.0.0.1", Port: silentProviderPort(t, how), MaxConnections: 2, Priority: 1, Backbone: "bb"},
				{Host: "localhost", Port: gone.port(), MaxConnections: 2, Priority: 2, Backbone: "bb"},
			}, 0)
			c.retries = 2
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, _, err := c.Stat(ctx, "gone@test")
			if !IsArticleNotFoundError(err) || IsPartialNotFound(err) {
				t.Fatalf("err = %v (430=%v partial=%v), want a complete 430", err, IsArticleNotFoundError(err), IsPartialNotFound(err))
			}
		})
	}
}

func fetchBodyCtx(t *testing.T, c *Client, id string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var out bytes.Buffer
	return c.ExecuteWithFailover(ctx, func(conn *Connection) error {
		out.Reset()
		_, _, err := conn.StreamBodyMeta(id, &out)
		return err
	})
}

// A corrupt copy on one provider while the provider holding the article
// gave no answer (its checkout failed, or it answered busy) is not a
// verdict every provider gave: the decode error comes back marked partial,
// naming that provider.
func TestFailoverCorruptCopyIsPartialWhenAProviderGaveNoAnswer(t *testing.T) {
	skipWithoutCRCDecoder(t)
	data := testPayload()

	t.Run("holder_never_asked", func(t *testing.T) {
		bad := startFakeNNTP(t, 0)
		bad.bodies = map[string]string{"seg@test": yencWire(data, 36)}
		c := newStatTestClient(t, []config.UsenetProvider{
			{Host: "127.0.0.1", Port: bad.port(), MaxConnections: 2, Priority: 1},
			{Host: "localhost", Port: closedPort(t), MaxConnections: 2, Priority: 2},
		}, 100)
		err := fetchBodyCtx(t, c, "seg@test")
		if !IsCorruptArticleError(err) {
			t.Fatalf("err = %v, want the corrupt-article decode error", err)
		}
		if !IsPartialNotFound(err) {
			t.Fatalf("err = %v reads as a complete answer although localhost was never asked", err)
		}
		if got := UnaskedProviders(err); !slices.Equal(got, []string{"localhost"}) {
			t.Errorf("unasked = %v, want [localhost]", got)
		}
	})

	// The holder gives no answer first, then the other provider serves a
	// corrupt copy. Failover settles on the decode error (retries 0) or on
	// the holder's own last error after asking it again (retries 2); either
	// way the error must not read as a complete answer.
	for _, how := range noAnswerShapes {
		for _, retries := range []int{0, 2} {
			t.Run("holder_"+strings.Fields(how)[0]+"_retries_"+string(rune('0'+retries)), func(t *testing.T) {
				bad := startFakeNNTP(t, 0)
				bad.bodies = map[string]string{"seg@test": yencWire(data, 36)}
				skipUnlessLocalhostReaches(t, bad.port())
				c := newStatTestClient(t, []config.UsenetProvider{
					{Host: "127.0.0.1", Port: silentProviderPort(t, how), MaxConnections: 2, Priority: 1},
					{Host: "localhost", Port: bad.port(), MaxConnections: 2, Priority: 2},
				}, 100)
				c.retries = retries
				err := fetchBodyCtx(t, c, "seg@test")
				if IsCorruptArticleError(err) && !IsPartialNotFound(err) {
					t.Fatalf("err = %v reads as a complete answer although 127.0.0.1 gave no answer (%s)", err, how)
				}
				if IsPartialNotFound(err) && !slices.Equal(UnaskedProviders(err), []string{"127.0.0.1"}) {
					t.Errorf("unasked = %v, want [127.0.0.1]", UnaskedProviders(err))
				}
				if retries == 0 && !IsCorruptArticleError(err) {
					t.Fatalf("err = %v, want the corrupt-article decode error", err)
				}
				if err == nil || IsArticleNotFoundError(err) {
					t.Fatalf("err = %v, want an error that is no 430", err)
				}
			})
		}
	}

	// After a 430 elsewhere: the corrupt copy is what failover settles on,
	// and the third provider was never asked.
	t.Run("after_430_holder_never_asked", func(t *testing.T) {
		gone := startFakeNNTP(t, 0)
		bad := startFakeNNTP(t, 0)
		bad.bodies = map[string]string{"seg@test": yencWire(data, 36)}
		skipUnlessLocalhostReaches(t, bad.port())
		c := newStatTestClient(t, []config.UsenetProvider{
			{Host: "127.0.0.1", Port: gone.port(), MaxConnections: 2, Priority: 1},
			{Host: "localhost", Port: bad.port(), MaxConnections: 2, Priority: 2},
			{Host: "[::1]", Port: closedPort(t), MaxConnections: 2, Priority: 3},
		}, 100)
		err := fetchBodyCtx(t, c, "seg@test")
		if gone.bodyReqs.Load() != 1 || bad.bodyReqs.Load() != 1 {
			t.Fatalf("BODY requests gone=%d bad=%d, want 1 each", gone.bodyReqs.Load(), bad.bodyReqs.Load())
		}
		if !IsCorruptArticleError(err) || !IsPartialNotFound(err) {
			t.Fatalf("err = %v (corrupt=%v partial=%v), want a partial corrupt error", err, IsCorruptArticleError(err), IsPartialNotFound(err))
		}
		if got := UnaskedProviders(err); !slices.Equal(got, []string{"[::1]"}) {
			t.Errorf("unasked = %v, want [[::1]]", got)
		}
	})

	// Control: corrupt on every provider stays a complete decode error.
	t.Run("corrupt_everywhere", func(t *testing.T) {
		a := startFakeNNTP(t, 0)
		a.bodies = map[string]string{"seg@test": yencWire(data, 1)}
		b := startFakeNNTP(t, 0)
		b.bodies = map[string]string{"seg@test": yencWire(data, 23)}
		pa, pb := twoLocalProviders(t, a, b)
		c := newStatTestClient(t, []config.UsenetProvider{pa, pb}, 100)
		c.retries = 2
		err := fetchBodyCtx(t, c, "seg@test")
		if !IsCorruptArticleError(err) || IsPartialNotFound(err) {
			t.Fatalf("err = %v (corrupt=%v partial=%v), want a complete corrupt error", err, IsCorruptArticleError(err), IsPartialNotFound(err))
		}
	})
}
