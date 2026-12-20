package nntp

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// A 451 that names an article is that provider saying it does not hold it;
// a bare 451 is still a refusal.
func TestClassifyArticleReply451(t *testing.T) {
	if err := classifyArticleReply(451, "0 <a@test>"); err.Type != ErrorTypeArticleNotFound {
		t.Fatalf("451 naming an article: type %v, want not-found", err.Type)
	}
	if err := classifyArticleReply(451, "transfer rejected"); err.Type != ErrorTypeProtocol {
		t.Fatalf("bare 451: type %v, want a protocol refusal", err.Type)
	}
	if err := classifyArticleReply(430, "no such article"); err.Type != ErrorTypeArticleNotFound {
		t.Fatalf("430: type %v, want not-found", err.Type)
	}
	if err := classifyNNTPError(451, "0 <a@test>"); err.Type != ErrorTypeProtocol {
		t.Fatalf("classifyNNTPError(451) = %v: non-article replies keep the refusal reading", err.Type)
	}
}

// A provider answering "451 0 <id>" for an article it dropped, between
// found articles: the window carries on, the 451 is that article's
// not-found, and nothing is charged as a refusal or penalty.
func TestStatBatch451NamingTheArticleIsNotFound(t *testing.T) {
	srv := startFakeNNTP(t, 0)
	srv.refuse = map[string]string{"b@test": "451 0 <b@test>"}
	c, p := pipelineTestClient(t, srv)

	res, err := c.batchStatOnProvider(context.Background(), p, []string{"a@test", "b@test", "c@test"})
	if err != nil {
		t.Fatalf("batchStatOnProvider: %v", err)
	}
	if !res[0].Available || !res[2].Available {
		t.Fatalf("found articles around the 451: %+v", res)
	}
	if res[1].Available || !IsArticleNotFoundError(res[1].Error) {
		t.Fatalf("451 slot = %+v, want article-not-found", res[1])
	}
	if idle, slots := idleConns(c, p.Host); idle != 1 || slots != 0 {
		t.Fatalf("pool: idle %d, checked out %d, want the connection pooled again", idle, slots)
	}
	for _, key := range []string{"session_refused", "stat_penalties", "cooldowns"} {
		if got := healthTotal(c, p.Host, key); got != 0 {
			t.Errorf("%s = %d, want 0", key, got)
		}
	}
}

// A 451 naming another article is out of step, as a 223 for another
// article is: never a not-found for the one asked.
func TestStatBatch451NamingAnotherArticleIsDesync(t *testing.T) {
	srv := startFakeNNTP(t, 0)
	srv.refuse = map[string]string{"b@test": "451 0 <other@test>"}
	c, p := pipelineTestClient(t, srv)

	res, err := c.batchStatOnProvider(context.Background(), p, []string{"a@test", "b@test"})
	if !errors.Is(err, errStatDesync) {
		t.Fatalf("err = %v, want a desync", err)
	}
	for _, r := range res {
		if r.Available || IsArticleNotFoundError(r.Error) {
			t.Fatalf("result %+v: a desynced window must not carry verdicts", r)
		}
	}
}

// A bare 451 (no article named) is still a session refusal.
func TestStatBatchBare451IsStillARefusal(t *testing.T) {
	srv := startFakeNNTP(t, 0)
	srv.refuse = map[string]string{"b@test": "451 go away"}
	c, p := pipelineTestClient(t, srv)

	_, err := c.batchStatOnProvider(context.Background(), p, []string{"a@test", "b@test"})
	var refused *statRefusal
	if !errors.As(err, &refused) {
		t.Fatalf("err = %v, want a STAT refusal", err)
	}
	if got := healthTotal(c, p.Host, "session_refused"); got != 1 {
		t.Errorf("session_refused = %d, want 1", got)
	}
}

// BODY failover: one provider answers "451 0 <id>", the other 430. The
// article settles as not-found, and the 451 neither counts as a refusal
// nor puts its provider in a dial cooldown.
func TestBody451AndElsewhere430SettlesNotFound(t *testing.T) {
	a := startFakeNNTP(t, 0)
	a.refuse = map[string]string{"seg@test": "451 0 <seg@test>"}
	b := startFakeNNTP(t, 0)
	pa, pb := twoLocalProviders(t, a, b)
	c := newStatTestClient(t, []config.UsenetProvider{pa, pb}, 100)

	err := c.ExecuteWithFailover(context.Background(), func(conn *Connection) error {
		var out bytes.Buffer
		_, _, err := conn.StreamBodyMeta("seg@test", &out)
		return err
	})
	if !IsArticleNotFoundError(err) {
		t.Fatalf("err = %v, want article-not-found once every provider lacks it", err)
	}
	if a.bodyReqs.Load() != 1 || b.bodyReqs.Load() != 1 {
		t.Fatalf("BODY requests %d/%d, want each provider asked once", a.bodyReqs.Load(), b.bodyReqs.Load())
	}
	for _, key := range []string{"session_refused", "cooldowns"} {
		if got := healthTotal(c, pa.Host, key); got != 0 {
			t.Errorf("%s on the 451 provider = %d, want 0", key, got)
		}
	}
}
