package config

import "testing"

// An unset bind address and 0.0.0.0 listen on the same interfaces, so moving
// between them needs no restart. A real address change still does.
func TestBindAddressRestart(t *testing.T) {
	for _, tc := range []struct {
		from, to string
		restart  bool
	}{
		{"", "0.0.0.0", false},
		{"0.0.0.0", "", false},
		{"", "127.0.0.1", true},
		{"0.0.0.0", "127.0.0.1", true},
		{"127.0.0.1", "", true},
	} {
		before, after := &Config{BindAddress: tc.from}, &Config{BindAddress: tc.to}
		if got := before.RequiresRestart(after); got != tc.restart {
			t.Errorf("bind %q to %q: restart = %v, want %v", tc.from, tc.to, got, tc.restart)
		}
	}
}
