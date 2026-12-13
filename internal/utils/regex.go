package utils

import (
	"path/filepath"
	"strings"
)

// videoExtensions is a set of known video file extensions (lowercase, without dot)
var videoExtensions = map[string]struct{}{
	"webm": {}, "m4v": {}, "3gp": {}, "nsv": {}, "ty": {},
	"rm": {}, "rmvb": {}, "ifo": {}, "mov": {}, "qt": {},
	"divx": {}, "xvid": {}, "bivx": {}, "nrg": {}, "pva": {}, "wmv": {},
	"asf": {}, "asx": {}, "ogm": {}, "ogv": {}, "m2v": {}, "avi": {},
	"bin": {}, "dat": {}, "dvr-ms": {}, "mpg": {}, "mpeg": {}, "mp4": {},
	"avc": {}, "vp3": {}, "svq3": {}, "nuv": {}, "viv": {}, "dv": {},
	"fli": {}, "flv": {}, "wpl": {}, "vob": {}, "mkv": {}, "mk3d": {},
	"ts": {}, "wtv": {}, "m2ts": {},
}

// mediaExtensions is a set of known media file extensions (lowercase, without dot)
var mediaExtensions = func() map[string]struct{} {
	m := map[string]struct{}{
		"strm": {}, "m3u": {},
		// Audio
		"mp2": {}, "mp3": {}, "m4a": {}, "m4b": {}, "m4p": {}, "ogg": {},
		"oga": {}, "opus": {}, "wma": {}, "wav": {}, "wv": {}, "flac": {},
		"ape": {}, "aif": {}, "aiff": {}, "aifc": {},
	}
	for ext := range videoExtensions {
		m[ext] = struct{}{}
	}
	return m
}()

// RemoveInvalidChars cleans a release or file name into one path element:
// '/' and '\' become '-' (so "AC/DC" reads "AC-DC"), and control characters
// and <>:"|?* are dropped. It does not handle "." or ".."; see
// PathElementName for that.
func RemoveInvalidChars(value string) string {
	return strings.Map(func(r rune) rune {
		if r == '/' || r == '\\' {
			return '-'
		}
		if r < 32 || strings.ContainsRune(`<>:"|?*`, r) {
			return -1
		}
		return r
	}, value)
}

// PathElementName makes name safe to use as one folder name inside a
// category folder: invalid characters are cleaned as in RemoveInvalidChars
// and leading dots are stripped, so "..", "." and "../x" can never name the
// category folder or anything above it. It returns fallback when nothing is
// left.
func PathElementName(name, fallback string) string {
	name = strings.TrimLeft(strings.TrimSpace(RemoveInvalidChars(name)), ".")
	if strings.TrimSpace(name) == "" {
		return fallback
	}
	return name
}

// IsPathElement reports whether s is exactly one plain path element: not
// empty, not "." or "..", with no '/' or '\' and no control character.
// Categories must pass it, since they are joined into download_folder.
func IsPathElement(s string) bool {
	if s == "" || s == "." || s == ".." || strings.TrimSpace(s) != s {
		return false
	}
	for _, r := range s {
		if r == '/' || r == '\\' || r < 32 || r == 0x7f {
			return false
		}
	}
	return true
}

func RemoveExtension(value string) string {
	ext := filepath.Ext(value)
	if ext == "" {
		return value
	}
	// Remove the leading dot and lowercase for lookup
	extLower := strings.ToLower(ext[1:])
	if _, ok := mediaExtensions[extLower]; ok {
		name := value[:len(value)-len(ext)]
		if name != "" && name != "." {
			return name
		}
	}
	return value
}

func IsMediaFile(path string) bool {
	ext := filepath.Ext(path)
	if ext == "" {
		return false
	}
	extLower := strings.ToLower(ext[1:])
	_, ok := mediaExtensions[extLower]
	return ok
}

func IsVideoFile(path string) bool {
	ext := filepath.Ext(path)
	if ext == "" {
		return false
	}
	_, ok := videoExtensions[strings.ToLower(ext[1:])]
	return ok
}
