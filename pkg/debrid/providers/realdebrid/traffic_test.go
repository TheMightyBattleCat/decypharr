package realdebrid

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

// A used-up allowance sets the download key aside; "too many requests" does not.
func TestUnrestrictTrafficCodesSetKeyAside(t *testing.T) {
	for code, setAside := range map[int]bool{23: true, 34: false, 36: true} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusForbidden)
				fmt.Fprintf(w, `{"error":"refused","error_code":%d}`, code)
			}))
			defer server.Close()
			provider := &RealDebrid{Host: server.URL, config: config.Debrid{Name: "realdebrid"}, logger: zerolog.Nop()}
			provider.accountsManager = account.NewManager(config.Debrid{Name: "realdebrid", DownloadAPIKeys: []string{"token"}}, nil, zerolog.Nop())
			key, err := provider.accountsManager.GetAccount("token")
			if err != nil {
				t.Fatal(err)
			}
			*key.Client() = *request.New(request.WithMaxRetries(0))

			_, err = provider.GetDownloadLink(t.Context(), "id", &types.File{Link: "https://host/file"})
			if !errors.Is(err, customerror.TrafficExceededError) {
				t.Fatalf("error = %v, want traffic exceeded", err)
			}
			if got := key.Disabled.Load(); got != setAside {
				t.Fatalf("set aside = %v, want %v", got, setAside)
			}
		})
	}
}
