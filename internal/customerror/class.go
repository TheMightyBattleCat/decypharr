package customerror

import "errors"

// Class says whose fault a job error is: the release's, or decypharr's own.
// The download history shows Failed for a release fault, and the Arr
// blocklists the release; a local fault (our disk, a provider that gave no
// answer) says nothing about the release.
type Class string

const (
	// ClassUnknown is every error nobody classed: it fails the job as it
	// always did.
	ClassUnknown Class = "unknown"
	// ClassRelease is a fault of the release itself (confirmed missing
	// articles, a container that cannot be read).
	ClassRelease Class = "release"
	// ClassLocal is a fault on our side. Only a caller that retries the
	// job by itself may set it: a local error never marks the job Failed,
	// so without that retry the job would wait for good.
	ClassLocal Class = "local"
)

type classError struct {
	err   error
	class Class
}

func (e *classError) Error() string { return e.err.Error() }
func (e *classError) Unwrap() error { return e.err }

// WithClass returns err marked with class. A nil err stays nil.
func WithClass(err error, class Class) error {
	if err == nil {
		return nil
	}
	return &classError{err: err, class: class}
}

// ClassOf returns the class of err: the outermost one set with WithClass,
// so a caller can change the class of an error it wraps. An error with no
// class set is ClassUnknown.
func ClassOf(err error) Class {
	if ce, ok := errors.AsType[*classError](err); ok {
		return ce.class
	}
	return ClassUnknown
}
