package manager

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The decode windows are spread over the video stream's own length when an
// audio or subtitle track makes the container longer: no window may start
// after the video ends, where ffprobe decodes the last frames and the position
// check calls the file assembled out of order. Layout of the x265 BluRay
// episode that was flagged: video 2635.68 s, container (audio) 2958.94 s.
func TestCheck_WindowsStayInsideTheVideoStream(t *testing.T) {
	const videoEnd = 2635.68
	for _, tc := range []struct {
		name  string
		video string
	}{
		{"Matroska DURATION tag", `"tags":{"DURATION":"00:43:55.680000000"}`},
		{"MP4 stream duration", `"duration":"2635.680000"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, calls := newTreeChecker(nil, nil)
			f.binPath = newFakeFFProbeBinary(t, fmt.Sprintf(`{"format":{"duration":"2958.944000"},"streams":[{"codec_type":"video","avg_frame_rate":"24000/1001",%s},{"codec_type":"audio"}]}`, tc.video))
			f.baseURL = "http://127.0.0.1:1/"

			ok, reason, _, _ := f.check(context.Background(), "E", "f.mkv",
				expectedRuntime{Seconds: 2640, EpisodeCountConfirmed: true, Bytes: testSmall}, false, verifyBudgetFor(testSmall))
			if !ok {
				t.Fatalf("check = broken (%s), want the fake's clean pass", reason)
			}
			if len(*calls) == 0 || len((*calls)[0].intervals) < 2 {
				t.Fatalf("probes = %v, want a spread", phases(*calls))
			}
			for _, iv := range (*calls)[0].intervals {
				start, _, _ := strings.Cut(iv, "%")
				sec, err := strconv.ParseFloat(start, 64)
				if err != nil {
					t.Fatalf("interval %q: %v", iv, err)
				}
				if sec+ffprobeDecodeWindowSpan.Seconds() > videoEnd {
					t.Errorf("window %q runs past the video's end at %.0f s", iv, videoEnd)
				}
			}
		})
	}
}

func TestDecodeDuration(t *testing.T) {
	c := 2959 * time.Second
	for _, tc := range []struct {
		name  string
		video time.Duration
		want  time.Duration
	}{
		{"video shorter", 2636 * time.Second, 2636 * time.Second},
		{"no video length", 0, c},
		{"video as long", c, c},
		{"video longer", c + time.Second, c},
		{"video under half: not trusted", 1400 * time.Second, c},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := decodeDuration(c, tc.video); got != tc.want {
				t.Fatalf("decodeDuration = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestParseTagDuration(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"00:43:55.680000000": 43*time.Minute + 55680*time.Millisecond,
		"01:02:03":           time.Hour + 2*time.Minute + 3*time.Second,
		"":                   0,
		"N/A":                0,
		"43:55.68":           0,
	} {
		if got := parseTagDuration(in); got != want {
			t.Errorf("parseTagDuration(%q) = %v, want %v", in, got, want)
		}
	}
}
