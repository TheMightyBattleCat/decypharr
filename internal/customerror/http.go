package customerror

import (
	"errors"
	"fmt"
)

var HosterUnavailableError = (&Error{
	statusCode: 503,
	err:        errors.New("hoster is unavailable"),
	Code:       "hoster_unavailable",
}).Retryable() // 503 Service Unavailable is transient

var UsenetSegmentMissingError = &Error{
	statusCode: 404,
	err:        errors.New("usenet segment is missing"),
	Code:       "usenet_segment_missing",
}

var TrafficExceededError = &Error{
	statusCode: 503,
	err:        errors.New("traffic limit exceeded"),
	Code:       "traffic_exceeded",
}

var TorrentNotFoundError = &Error{
	statusCode: 404,
	err:        errors.New("torrent not found"),
	Code:       "torrent_not_found",
}

var TooManyActiveDownloadsError = (&Error{
	statusCode: 509,
	err:        errors.New("too many active downloads"),
	Code:       "too_many_active_downloads",
}).Retryable() // slot exhaustion is transient — retry after backoff

var TorrentNotCachedError = (&Error{
	statusCode: 404,
	err:        errors.New("torrent not cached"),
	Code:       "torrent_not_cached",
}).Retryable()

var TorrentBlockedError = (&Error{
	statusCode: 451,
	err:        errors.New("torrent blocked for legal reasons"),
	Code:       "torrent_blocked",
}).Permanent()

// ProviderAuthError marks a provider refusing the API key or account. It
// says nothing about the torrent, so providers return it together with
// ProviderTransientError.
var ProviderAuthError = (&Error{
	statusCode: 503,
	err:        errors.New("provider refused the API key"),
	Code:       "provider_auth",
}).Retryable()

// ProviderTransientError marks a provider answer that says nothing about
// the torrent: a transport error, a non-2xx other than the provider's
// "not found", or a body that cannot be decoded. A poll that gets one
// asks again later; it never fails the download.
var ProviderTransientError = (&Error{
	statusCode: 503,
	err:        errors.New("provider answer incomplete"),
	Code:       "provider_transient",
}).Retryable()

// NewProviderTransientError wraps err as a ProviderTransientError,
// keeping err in the chain. An error that is already one of this
// package's typed errors (not found, not cached, ...) is a complete
// answer and is returned unchanged, as is nil.
func NewProviderTransientError(err error) error {
	if err == nil {
		return nil
	}
	var typed *Error
	if errors.As(err, &typed) {
		return err
	}
	return fmt.Errorf("%w: %w", ProviderTransientError, err)
}
