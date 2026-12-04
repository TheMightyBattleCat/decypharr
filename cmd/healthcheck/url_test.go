package main

import "testing"

func TestLocalURLDialsTheBindAddress(t *testing.T) {
	tests := []struct {
		bind, base, endpoint, want string
	}{
		{"", "/", "version", "http://localhost:8282/version"},
		{"0.0.0.0", "/", "version", "http://localhost:8282/version"},
		{"::", "/", "version", "http://localhost:8282/version"},
		{"[::]", "/", "version", "http://localhost:8282/version"},
		{"192.168.1.10", "/", "version", "http://192.168.1.10:8282/version"},
		{"192.168.1.10", "/dp/", "webdav/", "http://192.168.1.10:8282/dp/webdav/"},
		{"::1", "/", "version", "http://[::1]:8282/version"},
		{"[::1]", "/dp/", "", "http://[::1]:8282/dp/"},
		{"nas.lan", "/", "", "http://nas.lan:8282/"},
	}
	for _, tt := range tests {
		if got := localURL(dialHost(tt.bind), "8282", tt.base, tt.endpoint); got != tt.want {
			t.Errorf("bind %q base %q endpoint %q: %q, want %q", tt.bind, tt.base, tt.endpoint, got, tt.want)
		}
	}
}
