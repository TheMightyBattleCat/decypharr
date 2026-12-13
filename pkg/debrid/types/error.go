package types

import (
	"errors"
	"fmt"
)

type Error struct {
	Message string `json:"message"`
	Code    string `json:"code"`
}

func (e *Error) Error() string {
	return e.Message
}

var NoActiveAccountsError = &Error{
	Message: "No active accounts",
	Code:    "no_active_accounts",
}

var ErrDownloadLinkNotFound = &Error{
	Message: "No download link found",
	Code:    "no_download_link",
}

var DownloadLinkExpiredError = &Error{
	Message: "Download link expired",
	Code:    "download_link_expired",
}

var EmptyDownloadLinkError = &Error{
	Message: "Download link is empty",
	Code:    "empty_download_link",
}

var InvalidDownloadLinkError = &Error{
	Message: "Download link is invalid",
	Code:    "invalid_download_link",
}

var ErrAvailabilityUnsupported = &Error{
	Message: "Availability checks are not supported",
	Code:    "availability_unsupported",
}

// ErrTorrentListIncomplete marks a torrent list that may miss torrents the
// provider still holds (a page came back empty before the reported total,
// or a listed torrent could not be read). GetTorrents returns it, wrapped,
// together with the torrents it did read: they are good to add or update,
// but a torrent missing from the list must not be taken as gone.
var ErrTorrentListIncomplete = errors.New("torrent list incomplete")

// ErrTorrentListLimited is the incomplete list a debrid's "limit" setting
// asks for: expected, so it is not reported as a failure.
var ErrTorrentListLimited = fmt.Errorf("torrent list stopped at the debrid's limit: %w", ErrTorrentListIncomplete)
