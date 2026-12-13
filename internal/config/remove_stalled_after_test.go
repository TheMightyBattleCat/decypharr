package config

import (
	"strings"
	"testing"
	"time"
)

// Settings save refuses a remove_stalled_after that does not parse or is
// not above zero, naming the field; blank and good values pass.
func TestValidateRemoveStalledAfter(t *testing.T) {
	for _, tc := range []struct {
		value string
		ok    bool
	}{
		{"", true},
		{"10m", true},
		{"2h", true},
		{"1 hour", false},
		{"0s", false},
		{"-5m", false},
	} {
		c := &Config{RemoveStalledAfter: tc.value}
		err := c.ValidateRemoveStalledAfter(time.ParseDuration)
		if (err == nil) != tc.ok {
			t.Errorf("%q: err = %v, want ok=%v", tc.value, err, tc.ok)
		}
		if err != nil && !strings.Contains(err.Error(), "remove_stalled_after") {
			t.Errorf("%q: error %q does not name the field", tc.value, err)
		}
	}
}
