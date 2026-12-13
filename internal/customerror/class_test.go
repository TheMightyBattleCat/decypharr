package customerror

import (
	"errors"
	"fmt"
	"testing"
)

func TestClassOf(t *testing.T) {
	base := errors.New("boom")
	for _, tc := range []struct {
		name string
		err  error
		want Class
	}{
		{"nil", nil, ClassUnknown},
		{"not classed", base, ClassUnknown},
		{"local", WithClass(base, ClassLocal), ClassLocal},
		{"release", WithClass(base, ClassRelease), ClassRelease},
		{"wrapped local", fmt.Errorf("outer: %w", WithClass(base, ClassLocal)), ClassLocal},
		{"outermost wins", WithClass(fmt.Errorf("outer: %w", WithClass(base, ClassLocal)), ClassUnknown), ClassUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := ClassOf(tc.err); got != tc.want {
				t.Errorf("ClassOf(%v) = %q, want %q", tc.err, got, tc.want)
			}
		})
	}

	if WithClass(nil, ClassLocal) != nil {
		t.Errorf("WithClass(nil) is not nil")
	}
	wrapped := WithClass(base, ClassLocal)
	if !errors.Is(wrapped, base) || wrapped.Error() != base.Error() {
		t.Errorf("WithClass changed the error: %v", wrapped)
	}
}
