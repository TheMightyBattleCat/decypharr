package manager

import (
	"context"
	"slices"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr"
)

// A media recheck that names no Arr asks them in the config's order.
func TestMediaRecheckAsksArrsInConfigOrder(t *testing.T) {
	repair := newTestRepairForFix(t)
	want := []string{"radarr-d", "radarr-a", "radarr-e", "radarr-c", "radarr-b"}
	var configured []config.Arr
	for _, name := range want {
		configured = append(configured, config.Arr{Name: name, Host: "http://" + name + ":7878", Token: "token"})
		repair.manager.arr.AddOrUpdate(arr.New(name, "http://"+name+":7878", "token", false, nil, "", ""))
	}
	if _, err := config.Update(func(c *config.Config) error { c.Arrs = configured; return nil }); err != nil {
		t.Fatal(err)
	}
	for range 20 {
		arrs, err := repair.resolveArrsForMedia(context.Background(), "", MediaIDAny)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, a := range arrs {
			got = append(got, a.Name)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("asked %v, want config order %v", got, want)
		}
	}
}
