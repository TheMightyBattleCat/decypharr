package config

import "os"

// The streaming buffers are mmap'd outside the Go heap, so their budgets
// (DFS buffer memory, usenet reader) do not count here: the automatic limit
// is a base for the program's own data plus heap headroom.
const (
	autoMemoryBase     int64 = 1 << 30
	autoMemoryHeadroom int64 = 1 << 30
)

// GoMemoryLimit returns the soft heap limit to apply at start, and whether to
// apply one. A GOMEMLIMIT in the environment always wins (apply=false), a
// positive Config.MemoryLimit is used as is, otherwise base plus headroom.
func (c *Config) GoMemoryLimit() (limit int64, apply bool) {
	if os.Getenv("GOMEMLIMIT") != "" {
		return 0, false
	}
	if c != nil && c.MemoryLimit > 0 {
		return c.MemoryLimit, true
	}
	return autoMemoryBase + autoMemoryHeadroom, true
}
