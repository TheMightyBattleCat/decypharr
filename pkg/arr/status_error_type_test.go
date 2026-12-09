package arr

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
)

// Each refused call carries a *StatusError with the code and the start of
// the Arr's answer.
func TestRefusedCallsCarryTheStatusError(t *testing.T) {
	_, srv := newRefusingArr(t, http.StatusBadRequest, nil)
	a := New("sonarr", srv.URL, "k", false, nil, "", "manual")

	_, importErr := a.Import("abc")
	_, _, nextErr := a.NextEpisode(context.Background(), 3, 1, 1)
	queueErr := a.removeQueueItems(map[int]bool{5: true}, true, true)
	for name, err := range map[string]error{"Import": importErr, "NextEpisode": nextErr, "removeQueueItems": queueErr} {
		var se *StatusError
		if !errors.As(err, &se) {
			t.Fatalf("%s: error %v is not a *StatusError", name, err)
		}
		if se.Code != http.StatusBadRequest || !strings.Contains(se.Body, "refused by the fake Arr") {
			t.Fatalf("%s: StatusError = %+v; want code 400 and the answer's body", name, se)
		}
	}
}
