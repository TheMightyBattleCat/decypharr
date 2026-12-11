package arr

import (
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
)

// A URL from a download client's login that points at a link-local or
// metadata address is not contacted.
func TestValidateSendsNothingToRefusedClientURLs(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	for _, host := range []string{
		"http://169.254.169.254",
		"https://169.254.1.2:8989/sonarr",
		"http://169.254.169.254.:80",
		"http://[::ffff:169.254.169.254]",
		"http://[fe80::]:8989",
		"http://[fe80::1%25lo0]:8989",
		"http://[fd00:ec2::254]",
		"localhost:8989",
	} {
		a := New("sonarr", host, "refused-url-key", false, nil, "", string(SourceAuto))
		if a.Validate() == nil {
			t.Errorf("%s: Validate passed", host)
		}
		// Every health request leaves a cached result behind.
		if _, sent := cachedValidation(validateKey{host: host, token: "refused-url-key"}); sent {
			t.Errorf("%s: a health request was made", host)
		}
	}
}

func TestCheckClientURLAcceptsLocalAndLANHosts(t *testing.T) {
	for _, host := range []string{
		"http://127.0.0.1:8989",
		"http://[::1]:8989",
		"http://192.168.1.10:7878/radarr",
		"https://10.0.0.5",
		"http://172.18.0.2:8989",
		"http://100.100.1.2:8989",
		"http://[fd12:3456::7]:8989",
		"http://sonarr:8989",
		"HTTP://Sonarr:8989",
	} {
		if err := checkClientURL(host); err != nil {
			t.Errorf("%s: %v", host, err)
		}
	}
}
