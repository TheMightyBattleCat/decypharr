package main

import (
	"net/http"
	"testing"
)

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
		{"fe80::1%en0", "/", "version", "http://[fe80::1%25en0]:8282/version"},
		{"[fe80::1%en0]", "/dp/", "version", "http://[fe80::1%25en0]:8282/dp/version"},
	}
	for _, tt := range tests {
		if got := localURL(dialHost(tt.bind), "8282", tt.base, tt.endpoint); got != tt.want {
			t.Errorf("bind %q base %q endpoint %q: %q, want %q", tt.bind, tt.base, tt.endpoint, got, tt.want)
		}
	}
}

// The zone of a link-local address has to be escaped in the URL, and has to
// come out of it as it was configured.
func TestLocalURLKeepsTheZoneOfALinkLocalAddress(t *testing.T) {
	url := localURL(dialHost("fe80::1%en0"), "8282", "/", "version")
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatalf("%q: %v", url, err)
	}
	if got := req.URL.Hostname(); got != "fe80::1%en0" {
		t.Fatalf("host of %q: %q, want %q", url, got, "fe80::1%en0")
	}
}
