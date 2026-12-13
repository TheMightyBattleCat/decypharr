package config

import "testing"

// A negative file size comes only from a broken layout; it must not pass the
// size filter the way an unreported size (0) does.
func TestValidateFileAllowedRefusesNegativeSize(t *testing.T) {
	c := &Config{AllowedExt: []string{"mkv"}, AllowSamples: true}
	if err := c.ValidateFileAllowed("Movie.mkv", -1700); err == nil {
		t.Error("a negative size was allowed")
	}
	if err := c.ValidateFileAllowed("Movie.mkv", 0); err != nil {
		t.Errorf("an unreported size (0) was refused: %v", err)
	}
	if err := c.ValidateFileAllowed("Movie.mkv", 1000); err != nil {
		t.Errorf("a positive size was refused: %v", err)
	}
}
