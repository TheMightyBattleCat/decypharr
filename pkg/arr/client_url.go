package arr

import (
	"fmt"
	"net/netip"
	"net/url"
	"strings"
)

// metadataAddrV6 is the IPv6 cloud metadata address. The IPv4 one,
// 169.254.169.254, is link-local.
var metadataAddrV6 = netip.MustParseAddr("fd00:ec2::254")

// checkClientURL vets an Arr URL that came from a download client's login
// before anything is sent to it: it must be http(s) and its host must not be
// a link-local or metadata address. Loopback and private addresses pass, as
// an Arr often runs on the same host or LAN. Only an address written in the
// URL is checked; a host name is not resolved.
func checkClientURL(host string) error {
	u, err := url.Parse(host)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return fmt.Errorf("arr host must be an http(s) URL")
	}
	addr, err := netip.ParseAddr(strings.TrimSuffix(u.Hostname(), "."))
	if err != nil {
		return nil // a host name
	}
	// A zone would stop the address matching metadataAddrV6.
	addr = addr.Unmap().WithZone("")
	if addr.IsLinkLocalUnicast() || addr == metadataAddrV6 {
		return fmt.Errorf("arr host must not be a link-local or metadata address")
	}
	return nil
}
