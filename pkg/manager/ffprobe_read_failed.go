package manager

import "strings"

// ffprobeReadFailedTag marks an ffprobe_unreadable or ffprobe_decode_error
// reason whose stderr shows the read itself failing rather than the
// container failing to parse or a frame failing to decode.
// checkConfirmed retries such a read and, if it fails again with no dead
// segment seen, ends inconclusive instead of broken.
const ffprobeReadFailedTag = " (read failed)"

// ffprobeReadFailedMarkers are what ffmpeg prints when the bytes stop coming
// (a short HTTP body, a dropped connection), as opposed to a parse error.
var ffprobeReadFailedMarkers = []string{
	"Stream ends prematurely",
	"Input/output error",
	"I/O error",
	"Connection reset",
	"Connection refused",
	"Connection timed out",
	"HTTP error",
	"Server returned 4", // our own WebDAV: a 404 or 401 says nothing about the file
	"Server returned 5",
	"Broken pipe",
}

// ffprobeReadFailed reports whether ffprobe's stderr shows a failed read.
func ffprobeReadFailed(stderr string) bool {
	for _, m := range ffprobeReadFailedMarkers {
		if strings.Contains(stderr, m) {
			return true
		}
	}
	return false
}

// webdavRefusal reports whether ffprobe's stderr shows the server answering
// the request with a 4xx, and returns the status ffmpeg printed.
func webdavRefusal(stderr string) (status string, refused bool) {
	const marker = "Server returned "
	_, rest, found := strings.Cut(stderr, marker+"4")
	if !found {
		return "", false
	}
	return "4" + firstLine(rest), true
}
