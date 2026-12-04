package manager

import "testing"

// The queue-processing job falls back to the default interval when
// refresh_interval is not one the scheduler can use, instead of not being
// scheduled at all.
func TestQueueProcessorIntervalFallsBackToTheDefault(t *testing.T) {
	cases := []struct {
		configured, want string
		ok               bool
	}{
		{"45s", "45s", true},
		{"12:00", "12:00", true},
		{"*/5 * * * *", "*/5 * * * *", true},
		{"", defaultQueueProcessorInterval, true},
		{"30", defaultQueueProcessorInterval, false},
		{"0s", defaultQueueProcessorInterval, false},
		{"-1m", defaultQueueProcessorInterval, false},
		{"xyz", defaultQueueProcessorInterval, false},
	}
	for _, cs := range cases {
		got, ok := queueProcessorInterval(cs.configured)
		if got != cs.want || ok != cs.ok {
			t.Errorf("queueProcessorInterval(%q) = %q, %v; want %q, %v", cs.configured, got, ok, cs.want, cs.ok)
		}
	}
}
