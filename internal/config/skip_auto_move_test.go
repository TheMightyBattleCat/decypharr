package config

import (
	"os"
	"reflect"
	"strings"
	"testing"
)

// skip_auto_move was parsed and saved but never read, so it is gone. A
// config.json or an environment that still has it loads as before, and the
// next save no longer writes it.
func TestRemovedSkipAutoMoveStillLoads(t *testing.T) {
	file := `{"session_secret":"s","strm":{"secret":"x"},"retries":7,"skip_auto_move":true}`
	path := writeDeprecatedConfig(t, file)
	t.Setenv("DECYPHARR_SKIP_AUTO_MOVE", "true")

	c := loadDeprecatedConfig(t)
	if c.Retries != 7 {
		t.Fatalf("retries = %d, want the file's 7", c.Retries)
	}
	if _, ok := reflect.TypeOf(*c).FieldByName("SkipAutoMove"); ok {
		t.Error("Config still has the SkipAutoMove field, which nothing reads")
	}
	if err := c.Save(); err != nil {
		t.Fatalf("save: %v", err)
	}
	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(saved), "skip_auto_move") {
		t.Fatalf("save wrote skip_auto_move back:\n%s", saved)
	}
}
