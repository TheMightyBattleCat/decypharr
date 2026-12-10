//go:build !linux

package config

import "os"

// reserveFileSpace reserves nothing outside Linux: a single-file bind mount,
// the one caller, is a Linux container setup.
func reserveFileSpace(*os.File, int64) error { return nil }
