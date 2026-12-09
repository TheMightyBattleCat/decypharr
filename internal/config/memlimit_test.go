package config

import "testing"

func TestGoMemoryLimit(t *testing.T) {
	t.Setenv("GOMEMLIMIT", "")
	if l, ok := (&Config{}).GoMemoryLimit(); !ok || l != 2<<30 {
		t.Fatalf("auto = %d, %v; want 2 GiB, true", l, ok)
	}
	if l, ok := (&Config{MemoryLimit: 5 << 30}).GoMemoryLimit(); !ok || l != 5<<30 {
		t.Fatalf("setting = %d, %v; want 5 GiB, true", l, ok)
	}
	t.Setenv("GOMEMLIMIT", "3GiB")
	if _, ok := (&Config{MemoryLimit: 5 << 30}).GoMemoryLimit(); ok {
		t.Fatal("GOMEMLIMIT set: limit must be left untouched")
	}
}
