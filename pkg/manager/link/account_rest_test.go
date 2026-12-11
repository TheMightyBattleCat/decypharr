package link

import (
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

type accountsClient struct {
	debrid.Client
	accounts *account.Manager
}

func (c accountsClient) AccountManager() *account.Manager { return c.accounts }

// A key the link check finds over its traffic limit rests until the daily
// reset: a successful account sync does not turn it back on.
func TestLinkCheckTrafficLimitSurvivesAccountSync(t *testing.T) {
	oldPath := config.GetMainPath()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(func() { config.SetConfigPath(oldPath) })
	for _, code := range []string{"bandwidth_exceeded", "quota_exceeded", "daily_limit_exceeded", "bytes_limit_reached"} {
		t.Run(code, func(t *testing.T) {
			mgr := account.NewManager(config.Debrid{Name: "d", DownloadAPIKeys: []string{"first", "second"}}, nil, zerolog.Nop())
			clients := xsync.NewMap[string, debrid.Client]()
			clients.Store("d", accountsClient{accounts: mgr})
			s := &Service{validated: xsync.NewMap[string, error](), clients: clients, logger: zerolog.Nop()}

			linkErr := ErrorCodeToLinkError(code)
			if !linkErr.ShouldDisableAccount() {
				t.Fatalf("%s does not disable the account", code)
			}
			if err := s.disableLinkAccount(types.DownloadLink{Debrid: "d", Token: "first"}, linkErr); err != nil {
				t.Fatalf("disableLinkAccount: %v", err)
			}
			first, err := mgr.GetAccount("first")
			if err != nil {
				t.Fatal(err)
			}
			if !first.Disabled.Load() {
				t.Fatal("the link check did not disable the key")
			}

			mgr.Sync(func(*account.Account) error { return nil })

			if !first.Disabled.Load() {
				t.Fatal("an account sync re-enabled the traffic-limited key before the daily reset")
			}
			for _, acc := range mgr.Active() {
				if acc.Token == "first" {
					t.Fatal("the traffic-limited key is still active after a sync")
				}
			}
		})
	}
}
