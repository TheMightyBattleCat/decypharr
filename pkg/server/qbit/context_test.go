package qbit

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

func newAuthenticationTestQBit(t *testing.T) *QBit {
	t.Helper()
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	config.Get().UseAuth = false

	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mgr.Stop(); err != nil {
			t.Error(err)
		}
	})
	return &QBit{manager: mgr}
}

func TestAuthenticateDoesNotOverwriteArrWithClientCredentials(t *testing.T) {
	q := newAuthenticationTestQBit(t)
	existing := arr.New("whisparr", "http://whisparr:6969", "arr-api-key", false, nil, "", string(arr.SourceAuto))
	q.manager.Arr().AddOrUpdate(existing)

	got, err := q.authenticate("whisparr", "homarr-user", "homarr-password")
	if err != nil {
		t.Fatalf("authenticate: %v", err)
	}
	if got.Host != existing.Host || got.Token != existing.Token {
		t.Fatalf("authenticated Arr = host %q token %q, want host %q token %q", got.Host, got.Token, existing.Host, existing.Token)
	}
	stored := q.manager.Arr().Get("whisparr")
	if stored.Host != existing.Host || stored.Token != existing.Token {
		t.Fatalf("stored Arr = host %q token %q, want host %q token %q", stored.Host, stored.Token, existing.Host, existing.Token)
	}
}

func TestAuthenticateDiscoversValidatedArrCredentials(t *testing.T) {
	q := newAuthenticationTestQBit(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v3/health" || r.Header.Get("X-Api-Key") != "arr-api-key" {
			http.Error(w, "unexpected Arr validation request", http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)

	got, err := q.authenticate("whisparr", server.URL, "arr-api-key")
	if err != nil {
		t.Fatalf("authenticate: %v", err)
	}
	if got.Host != server.URL || got.Token != "arr-api-key" || got.Source != arr.SourceAuto {
		t.Fatalf("authenticated Arr = %#v", got)
	}
	stored := q.manager.Arr().Get("whisparr")
	if stored == nil || stored.Host != server.URL || stored.Token != "arr-api-key" {
		t.Fatalf("stored Arr = %#v", stored)
	}
}

func TestPreferencesRequireAuthentication(t *testing.T) {
	q := newAuthenticationTestQBit(t)
	cfg := config.Get()
	cfg.UseAuth = true
	cfg.Auth = &config.Auth{Username: "admin", Password: "not-a-bcrypt-hash", APIToken: "api-token"}
	routes := q.Routes()
	for _, token := range []string{"", "wrong", "api-token"} {
		req := httptest.NewRequest(http.MethodGet, "/app/preferences", nil)
		if token != "" {
			req.SetBasicAuth("client", token)
		}
		response := httptest.NewRecorder()
		routes.ServeHTTP(response, req)
		want := http.StatusUnauthorized
		if token == "api-token" {
			want = http.StatusOK
		}
		if response.Code != want {
			t.Fatalf("token %q: status = %d, want %d", token, response.Code, want)
		}
	}
	response := httptest.NewRecorder()
	routes.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/app/version", nil))
	if response.Code != http.StatusOK {
		t.Fatalf("public version status = %d, want 200", response.Code)
	}
}

// TestDecodeAuthHeader covers the fix for the slice-bounds-out-of-range panic
// at pkg/server/qbit/context.go:60-62. When the base64-decoded payload contains
// no colon, strings.LastIndex returns -1 and the subsequent slice expression
// `bearer[:colonIndex]` panics with "slice bounds out of range [:-1]".
//
// Pre-fix the "no colon" cases panic; post-fix they return a clean error and
// let the caller respond with 401 instead of crashing the request handler
// (chi's Recoverer middleware catches the panic, but the goroutine traceback
// is logged on every occurrence).
func TestDecodeAuthHeader(t *testing.T) {
	tests := []struct {
		name         string
		header       string
		wantErr      bool
		wantUser     string
		wantPass     string
		mustNotPanic bool // documents the regression we're guarding against
	}{
		{
			name:     "well-formed Basic auth",
			header:   "Basic " + b64("alice:hunter2"),
			wantErr:  false,
			wantUser: "alice",
			wantPass: "hunter2",
		},
		{
			name:     "well-formed with colon in password",
			header:   "Basic " + b64("alice:hunt:er2"),
			wantErr:  false,
			wantUser: "alice:hunt", // strings.LastIndex => split on the last colon
			wantPass: "er2",
		},
		{
			// Empty payload — base64 of "" is "", decoded back is "". No colon.
			// PRE-FIX: panic.
			name:         "empty payload (the panic case)",
			header:       "Basic ",
			wantErr:      true,
			mustNotPanic: true,
		},
		{
			// Garbage that decodes successfully but has no colon.
			// PRE-FIX: panic.
			name:         "no-colon decoded bytes",
			header:       "Basic " + b64("just-a-token-no-colon"),
			wantErr:      true,
			mustNotPanic: true,
		},
		{
			// "Bearer xyz" splits to ["Bearer", "xyz"] (len == 2, so it doesn't
			// take the early-return path). "xyz" then fails base64 decoding
			// because the length isn't a multiple of 4 — surfaces as decode err.
			name:    "non-Basic scheme (token not valid base64)",
			header:  "Bearer xyz",
			wantErr: true,
		},
		{
			name:    "non-base64 payload",
			header:  "Basic !!!not-base64!!!",
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					if tt.mustNotPanic {
						t.Fatalf("decodeAuthHeader panicked on %q: %v (regression — function must return an error, not panic)", tt.header, r)
					}
					panic(r)
				}
			}()

			user, pass, err := decodeAuthHeader(tt.header)

			if tt.wantErr && err == nil {
				t.Errorf("expected an error for header=%q, got nil (user=%q, pass=%q)", tt.header, user, pass)
			}
			if !tt.wantErr && err != nil {
				t.Errorf("unexpected error for header=%q: %v", tt.header, err)
			}
			if tt.wantUser != "" && user != tt.wantUser {
				t.Errorf("user mismatch: got %q want %q", user, tt.wantUser)
			}
			if tt.wantPass != "" && pass != tt.wantPass {
				t.Errorf("pass mismatch: got %q want %q", pass, tt.wantPass)
			}
		})
	}
}

// b64 encodes a string as standard base64 with padding. Tiny helper so the
// test cases read like the wire format they represent.
func b64(s string) string {
	const alpha = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
	src := []byte(s)
	var sb strings.Builder
	for i := 0; i < len(src); i += 3 {
		var buf [3]byte
		n := copy(buf[:], src[i:])
		sb.WriteByte(alpha[buf[0]>>2])
		sb.WriteByte(alpha[(buf[0]&0x03)<<4|buf[1]>>4])
		if n > 1 {
			sb.WriteByte(alpha[(buf[1]&0x0f)<<2|buf[2]>>6])
		} else {
			sb.WriteByte('=')
		}
		if n > 2 {
			sb.WriteByte(alpha[buf[2]&0x3f])
		} else {
			sb.WriteByte('=')
		}
	}
	return sb.String()
}

// healthArr is a fake Arr that counts its health checks. With hang set it
// accepts the request and never answers.
func healthArr(t *testing.T, status int, hang bool) (string, *atomic.Int64) {
	t.Helper()
	calls := &atomic.Int64{}
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if hang {
			select {
			case <-release:
			case <-r.Context().Done():
			}
			return
		}
		w.WriteHeader(status)
	}))
	t.Cleanup(func() {
		close(release)
		server.Close()
	})
	return server.URL, calls
}

func TestAuthenticateDoesNotWaitOnAFailingArr(t *testing.T) {
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	unavailableURL, unavailableCalls := healthArr(t, http.StatusServiceUnavailable, false)
	hangingURL, hangingCalls := healthArr(t, http.StatusOK, true)

	for _, tc := range []struct {
		name  string
		url   string
		calls *atomic.Int64
	}{
		{"closed port", closed.URL, nil},
		{"unavailable", unavailableURL, unavailableCalls},
		{"hangs", hangingURL, hangingCalls},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q := newAuthenticationTestQBit(t)
			done := make(chan error, 1)
			go func() {
				// Three requests together, then three one after another.
				errs := make(chan error, 6)
				call := func() {
					a, err := q.authenticate("whisparr", tc.url, "failing-key")
					if err == nil && (a == nil || a.Host != "") {
						err = fmt.Errorf("unvalidated credentials were adopted: %v", a)
					}
					errs <- err
				}
				var wg sync.WaitGroup
				for range 3 {
					wg.Add(1)
					go func() {
						defer wg.Done()
						call()
					}()
				}
				wg.Wait()
				for range 3 {
					call()
				}
				var failed error
				for range 6 {
					failed = errors.Join(failed, <-errs)
				}
				done <- failed
			}()
			select {
			case err := <-done:
				if err != nil {
					t.Fatalf("authenticate: %v", err)
				}
			case <-time.After(7 * time.Second):
				t.Fatal("six requests were still waiting on the Arr after 7 s")
			}
			if tc.calls != nil && tc.calls.Load() != 1 {
				t.Fatalf("health calls = %d, want 1", tc.calls.Load())
			}
			if stored := q.manager.Arr().Get("whisparr"); stored != nil {
				t.Fatalf("stored Arr = %#v, want none", stored)
			}
		})
	}
}

func TestAuthenticateDoesNotRecheckTheStoredCredentials(t *testing.T) {
	q := newAuthenticationTestQBit(t)
	url, calls := healthArr(t, http.StatusOK, false)
	q.manager.Arr().AddOrUpdate(arr.New("whisparr", url, "stored-key", false, nil, "", string(arr.SourceAuto)))

	for _, password := range []string{"stored-key", "stored-key "} {
		if _, err := q.authenticate("whisparr", url, password); err != nil {
			t.Fatalf("authenticate: %v", err)
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("health calls = %d, want 0", calls.Load())
	}
}
