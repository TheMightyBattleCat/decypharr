package nntp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"syscall"

	nntpyenc "github.com/sirrobot01/decypharr/internal/nntp/yenc"
)

// Error types for NNTP operations
type ErrorType int

const (
	ErrorTypeUnknown ErrorType = iota
	ErrorTypeConnection
	ErrorTypeAuthentication
	ErrorTypeTimeout
	ErrorTypeArticleNotFound
	ErrorTypeGroupNotFound
	ErrorTypePermissionDenied
	ErrorTypeServerBusy
	ErrorTypeInvalidCommand
	ErrorTypeProtocol
	ErrorTypeYencDecode
	ErrorTypeNoAvailableConnection
)

// Error represents an NNTP-specific error
type Error struct {
	Type    ErrorType
	Code    int    // NNTP response code
	Message string // Error message
	Err     error  // Underlying error
}

func (e *Error) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("NNTP %s (code %d): %s - %v", e.Type.String(), e.Code, e.Message, e.Err)
	}
	return fmt.Sprintf("NNTP %s (code %d): %s", e.Type.String(), e.Code, e.Message)
}

func (e *Error) Unwrap() error {
	return e.Err
}

func (e *Error) Is(target error) bool {
	var t *Error
	if errors.As(target, &t) {
		return e.Type == t.Type
	}
	return false
}

// IsRetryable returns true if the error might be resolved by retrying
func (e *Error) IsRetryable() bool {
	switch e.Type {
	case ErrorTypeConnection, ErrorTypeTimeout, ErrorTypeServerBusy:
		return true
	case ErrorTypeArticleNotFound, ErrorTypeGroupNotFound, ErrorTypePermissionDenied, ErrorTypeAuthentication:
		return false
	default:
		return false
	}
}

// ShouldStopParsing returns true if this error should stop the entire parsing process
func (e *Error) ShouldStopParsing() bool {
	switch e.Type {
	case ErrorTypeAuthentication, ErrorTypePermissionDenied:
		return true // Critical auth issues
	case ErrorTypeConnection:
		return false // Can continue with other connections
	case ErrorTypeArticleNotFound:
		return false // Can continue searching for other articles
	case ErrorTypeServerBusy:
		return false // Temporary issue
	default:
		return false
	}
}

func (et ErrorType) String() string {
	switch et {
	case ErrorTypeConnection:
		return "CONNECTION"
	case ErrorTypeAuthentication:
		return "AUTHENTICATION"
	case ErrorTypeTimeout:
		return "TIMEOUT"
	case ErrorTypeArticleNotFound:
		return "ARTICLE_NOT_FOUND"
	case ErrorTypeGroupNotFound:
		return "GROUP_NOT_FOUND"
	case ErrorTypePermissionDenied:
		return "PERMISSION_DENIED"
	case ErrorTypeServerBusy:
		return "SERVER_BUSY"
	case ErrorTypeInvalidCommand:
		return "INVALID_COMMAND"
	case ErrorTypeProtocol:
		return "PROTOCOL"
	case ErrorTypeYencDecode:
		return "YENC_DECODE"
	default:
		return "UNKNOWN"
	}
}

// Helper functions to create specific errors
func NewConnectionError(err error) *Error {
	return &Error{
		Type:    ErrorTypeConnection,
		Message: "connection failed",
		Err:     err,
	}
}

func NewTimeoutError(err error) *Error {
	return &Error{
		Type:    ErrorTypeTimeout,
		Message: "operation timed out",
		Err:     err,
	}
}

func NewProtocolError(code int, message string) *Error {
	return &Error{
		Type:    ErrorTypeProtocol,
		Code:    code,
		Message: message,
	}
}

func NewYencDecodeError(err error) *Error {
	return &Error{
		Type:    ErrorTypeYencDecode,
		Message: "yEnc decode failed",
		Err:     err,
	}
}

func classifyTransferError(message string, err error) *Error {
	wrapped := fmt.Errorf("%s: %w", message, err)
	switch {
	case isTimeoutLike(err):
		return NewTimeoutError(wrapped)
	case isConnectionLike(err):
		return NewConnectionError(wrapped)
	default:
		return NewYencDecodeError(wrapped)
	}
}

func isTimeoutLike(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}

func isConnectionLike(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNABORTED) ||
		errors.Is(err, syscall.EPIPE) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "broken pipe") ||
		strings.Contains(msg, "use of closed network connection") ||
		strings.Contains(msg, "unexpected eof")
}

// classifyNNTPError classifies an NNTP response code into an error type
func classifyNNTPError(code int, message string) *Error {
	switch {
	case code == 430 || code == 423:
		return &Error{Type: ErrorTypeArticleNotFound, Code: code, Message: message}
	case code == 411:
		return &Error{Type: ErrorTypeGroupNotFound, Code: code, Message: message}
	case code == 502:
		return &Error{Type: ErrorTypePermissionDenied, Code: code, Message: message}
	case code == 503:
		// 503 = "Service temporarily unavailable" — transient, not a permission failure
		return &Error{Type: ErrorTypeServerBusy, Code: code, Message: message}
	case code == 481 || code == 482:
		return &Error{Type: ErrorTypeAuthentication, Code: code, Message: message}
	case code == 400:
		return &Error{Type: ErrorTypeServerBusy, Code: code, Message: message}
	case code == 500 || code == 501:
		return &Error{Type: ErrorTypeInvalidCommand, Code: code, Message: message}
	case code >= 400:
		return &Error{Type: ErrorTypeProtocol, Code: code, Message: message}
	default:
		return &Error{Type: ErrorTypeUnknown, Code: code, Message: message}
	}
}

// classifyArticleReply classifies a failed reply to an article command
// (ARTICLE, HEAD, BODY, STAT). A 451 that echoes a message ID is an answer
// about that article - the provider does not hold it - and is read as
// not-found like a 430. super.newsgroupdirect.com answers "451 0 <id>" to
// STAT, HEAD and BODY for articles it has dropped (a production install,
// 2026-12-20: every such ID was 430 on eweka, while live articles got
// 223/222 on the same session and the session stayed in step). Read as a
// refusal it failed whole STAT windows, benched the provider with a dial
// cooldown on every dead segment, and kept a dead article from ever
// settling as missing. A bare 451 stays a refusal.
func classifyArticleReply(code int, message string) *Error {
	if code == 451 && echoedMessageID(message) != "" {
		return &Error{Type: ErrorTypeArticleNotFound, Code: code, Message: message}
	}
	return classifyNNTPError(code, message)
}

func IsArticleNotFoundError(err error) bool {
	var nntpErr *Error
	if errors.As(err, &nntpErr) {
		return nntpErr.Type == ErrorTypeArticleNotFound
	}
	return false
}

// PartialNotFoundError is a not-found, or a corrupt copy, that failover
// settled on while some configured provider gave no answer for the
// article: its dial or checkout failed, it sat in its dial cooldown, it
// was outside the serving tier (over its hard quota), or it refused the
// command, hung up or answered busy. It unwraps to the 430 or the decode
// error, so IsArticleNotFoundError and IsCorruptArticleError still hold
// and playback pads as before; callers that turn either into a verdict
// against a release check IsPartialNotFound first, because the provider
// that gave no answer may hold the article.
type PartialNotFoundError struct {
	Err     error
	Unasked []string // hosts that gave no answer
}

func (e *PartialNotFoundError) Error() string { return e.Err.Error() }
func (e *PartialNotFoundError) Unwrap() error { return e.Err }

// IsPartialNotFound reports whether err is a not-found or a corrupt copy
// that not every provider answered.
func IsPartialNotFound(err error) bool {
	var p *PartialNotFoundError
	return errors.As(err, &p)
}

// UnaskedProviders returns the hosts a partial not-found never heard from,
// or nil.
func UnaskedProviders(err error) []string {
	var p *PartialNotFoundError
	if errors.As(err, &p) {
		return p.Unasked
	}
	return nil
}

// IsCorruptArticleError reports whether err is a decode failure caused by the
// article itself (wrong size, CRC mismatch, no =yend) rather than by the
// connection or the destination writer, which classifyTransferError also
// files under ErrorTypeYencDecode.
func IsCorruptArticleError(err error) bool {
	var nntpErr *Error
	return errors.As(err, &nntpErr) && nntpErr.Type == ErrorTypeYencDecode && nntpyenc.IsCorruptArticle(err)
}

func IsAuthenticationError(err error) bool {
	var nntpErr *Error
	if errors.As(err, &nntpErr) {
		return nntpErr.Type == ErrorTypeAuthentication
	}
	return false
}

// IsTimeoutError reports whether err is a read/stream timeout classified by
// this package (StreamBodyTimeout expiring on a stalled or crawling article),
// as opposed to a context deadline belonging to the caller. The two are
// distinct and a caller that wants "the fetch ran out of time" must check
// both: a fully idle connection trips the NNTP idle deadline and surfaces
// here, while an article that keeps trickling just under that deadline
// instead exhausts DownloadTimeout and surfaces as context.DeadlineExceeded.
func IsTimeoutError(err error) bool {
	var nntpErr *Error
	if errors.As(err, &nntpErr) {
		return nntpErr.Type == ErrorTypeTimeout
	}
	return false
}

func IsRetryableError(err error) bool {
	var nntpErr *Error
	if errors.As(err, &nntpErr) {
		return nntpErr.IsRetryable()
	}
	return false
}
