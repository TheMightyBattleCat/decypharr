package utils

import (
	"testing"
	"time"
)

// lag fails the test when the clock's three readings are not the current time.
func lag(t *testing.T, ct *CachedTime) {
	t.Helper()
	const slack = 50 * time.Millisecond
	if d := time.Since(ct.Now()); d > slack {
		t.Errorf("Now() is %s behind", d)
	}
	if d := time.Since(time.Unix(0, ct.UnixNano())); d > slack {
		t.Errorf("UnixNano() is %s behind", d)
	}
	if d := time.Now().Unix() - ct.Unix(); d > 1 {
		t.Errorf("Unix() is %d s behind", d)
	}
}

func TestCachedTimeMovesWithoutStart(t *testing.T) {
	ct := NewCachedTime()
	time.Sleep(2100 * time.Millisecond)
	lag(t, ct)
}

func TestCachedTimeFreshAsSoonAsStarted(t *testing.T) {
	ct := NewCachedTime()
	time.Sleep(2100 * time.Millisecond)
	ct.Start()
	defer ct.Stop()
	// Before the first tick.
	lag(t, ct)
}
