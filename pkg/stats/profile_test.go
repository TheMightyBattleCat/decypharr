package stats

import (
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	debridTypes "github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/manager"
)

// sharedProfileClient hands every caller the same cached *Profile, as the
// lazily cached providers do.
type sharedProfileClient struct {
	debrid.Client
	profile  *debridTypes.Profile
	accounts *account.Manager
}

func (c *sharedProfileClient) GetProfile() (*debridTypes.Profile, error) { return c.profile, nil }
func (c *sharedProfileClient) AccountManager() *account.Manager          { return c.accounts }

// The collector names each debrid's profile after its configured name. It
// must do so on its own copy, not on the provider's cached profile, which
// other collections (and the provider) read at the same time. Run with -race.
func TestCollectDebridsLeavesTheProvidersProfileAlone(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	cfg := config.Get()
	dc := config.Debrid{Name: "rd", Provider: "realdebrid"}
	cfg.Debrids = []config.Debrid{dc}

	mgr, err := manager.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = mgr.Stop() })
	shared := &debridTypes.Profile{Name: "account", Username: "user"}
	mgr.Clients().Store("rd", &sharedProfileClient{profile: shared, accounts: account.NewManager(dc, nil, zerolog.Nop())})

	c := &Collector{mgr: mgr, logger: zerolog.Nop(), profileCache: map[string]*debridTypes.Profile{}, profileTTL: time.Minute}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got := c.collectDebrids(cfg)
			if len(got) != 1 || got[0].Profile.Name != "rd" || got[0].Profile.Username != "user" {
				t.Errorf("stats = %+v", got)
			}
		}()
	}
	wg.Wait()
	if shared.Name != "account" {
		t.Fatalf("provider's cached profile renamed to %q", shared.Name)
	}
}
