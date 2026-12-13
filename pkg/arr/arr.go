package arr

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	json "github.com/bytedance/sonic"
	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/internal/utils"
	"golang.org/x/sync/singleflight"
)

// Type is a type of arr
type Type string

type Source string

const (
	SourceAuto   Source = "auto"
	SourceManual Source = "manual"
)

// clientPair holds one client that verifies certificates and one that
// does not; an Arr's tls_skip_verify picks between them.
type clientPair struct {
	once    [2]sync.Once
	clients [2]*request.Client
}

func (p *clientPair) get(skipTLSVerify bool, build func(skipTLSVerify bool) *request.Client) *request.Client {
	i := 0
	if skipTLSVerify {
		i = 1
	}
	p.once[i].Do(func() { p.clients[i] = build(skipTLSVerify) })
	return p.clients[i]
}

var (
	sharedClients clientPair // PUT and DELETE: idempotent, keep 5 retries
	readClients   clientPair // GET: one retry
	postClients   clientPair // POST: never retried
)

// Per-call deadlines for RequestCtx. A GET can be a whole-library list (a
// large Radarr's movie list), so it gets longer than a single write. The
// deadline covers every attempt and the body read; the transport's 30 s
// wait for response headers still applies to each attempt. Variables so
// tests can shorten them.
var (
	arrReadTimeout  = 3 * time.Minute
	arrWriteTimeout = 60 * time.Second
)

func newArrClient(skip bool, retries int) *request.Client {
	return request.New(
		request.WithTimeout(0),
		request.WithMaxRetries(retries),
		request.WithSkipTLSVerify(skip),
	)
}

func getSharedClient(skipTLSVerify bool) *request.Client {
	return sharedClients.get(skipTLSVerify, func(skip bool) *request.Client {
		return newArrClient(skip, 5)
	})
}

// clientFor picks the client for a method: a GET is retried once, a POST
// (an Arr command, not safe to send twice) never, PUT and DELETE as before.
func clientFor(method string, skipTLSVerify bool) *request.Client {
	switch method {
	case http.MethodGet, http.MethodHead:
		return readClients.get(skipTLSVerify, func(skip bool) *request.Client {
			return newArrClient(skip, 1)
		})
	case http.MethodPost, http.MethodPatch:
		return postClients.get(skipTLSVerify, func(skip bool) *request.Client {
			return newArrClient(skip, 0)
		})
	default:
		return getSharedClient(skipTLSVerify)
	}
}

// cancelOnClose ends a call's deadline context when the caller closes the
// body it was handed.
type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (c *cancelOnClose) Close() error {
	err := c.ReadCloser.Close()
	c.cancel()
	return err
}

var importClients clientPair

// manualImportScanTimeout bounds a manualimport scan. Sonarr ffprobes every
// file in the download before it answers, so a season pack on a busy box can
// take minutes, far past the shared transport's 30 s header timeout.
const manualImportScanTimeout = 10 * time.Minute

// getImportClient returns the client used for manualimport scans. It never
// retries: a retry does not cancel the scan Sonarr is already running, it
// starts another one beside it.
func getImportClient(skipTLSVerify bool) *request.Client {
	return importClients.get(skipTLSVerify, func(skip bool) *request.Client {
		transport := &http.Transport{
			TLSClientConfig:       &tls.Config{InsecureSkipVerify: skip},
			DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 15 * time.Second}).DialContext,
			MaxIdleConnsPerHost:   4,
			IdleConnTimeout:       30 * time.Second,
			ResponseHeaderTimeout: manualImportScanTimeout,
			ForceAttemptHTTP2:     true,
		}
		return request.New(
			request.WithTimeout(manualImportScanTimeout),
			request.WithMaxRetries(0),
			request.WithTransport(transport),
		)
	})
}

const (
	// validateTimeout bounds the health check in Validate: a SABnzbd or
	// qBittorrent request is waiting on it.
	validateTimeout = 5 * time.Second
	// validateResultTTL is how long Validate answers from its last result for
	// a host and API key instead of asking the Arr again.
	validateResultTTL = time.Minute
)

var (
	validateClients clientPair

	validateFlight  singleflight.Group
	validateMu      sync.Mutex
	validateResults = map[validateKey]validateResult{}
)

type validateKey struct {
	host, token   string
	skipTLSVerify bool
}

type validateResult struct {
	err     error
	expires time.Time
}

// getValidateClient returns the client used by Validate. It never retries, so
// one validation costs at most validateTimeout.
func getValidateClient(skipTLSVerify bool) *request.Client {
	return validateClients.get(skipTLSVerify, func(skip bool) *request.Client {
		return request.New(
			request.WithTimeout(validateTimeout),
			request.WithMaxRetries(0),
			request.WithSkipTLSVerify(skip),
		)
	})
}

func cachedValidation(key validateKey) (error, bool) {
	validateMu.Lock()
	defer validateMu.Unlock()
	res, ok := validateResults[key]
	if !ok || time.Now().After(res.expires) {
		return nil, false
	}
	return res.err, true
}

func cacheValidation(key validateKey, err error) {
	validateMu.Lock()
	defer validateMu.Unlock()
	now := time.Now()
	// Callers choose the host and key, so expired results are dropped here.
	for k, res := range validateResults {
		if now.After(res.expires) {
			delete(validateResults, k)
		}
	}
	validateResults[key] = validateResult{err: err, expires: now.Add(validateResultTTL)}
}

const (
	Sonarr  Type = "sonarr"
	Radarr  Type = "radarr"
	Lidarr  Type = "lidarr"
	Readarr Type = "readarr"
	Others  Type = "others"
)

type Arr struct {
	Name  string `json:"name"`
	Host  string `json:"host"`
	Token string `json:"token"`

	Type             Type   `json:"type"`
	SkipRepair       bool   `json:"skip_repair"`
	DownloadUncached *bool  `json:"download_uncached"`
	SelectedDebrid   string `json:"selected_debrid,omitempty"` // The debrid service selected for this arr
	Source           Source `json:"source,omitempty"`          // The source of the arr, e.g. "auto", "manual". Auto means it was automatically detected from the arr
	// TLSSkipVerify accepts any certificate from this Arr (config.Arr's
	// tls_skip_verify). Set after New by whoever builds the Arr from config.
	TLSSkipVerify bool `json:"tls_skip_verify,omitempty"`
}

func New(name, host, token string, skipRepair bool, downloadUncached *bool, selectedDebrid, source string) *Arr {
	return &Arr{
		Name:             name,
		Host:             host,
		Token:            strings.TrimSpace(token),
		Type:             inferType(host, name),
		SkipRepair:       skipRepair,
		DownloadUncached: downloadUncached,
		SelectedDebrid:   selectedDebrid,
		Source:           Source(source),
	}
}

// RequestCtx issues an HTTP request bound to ctx. Cancellation of ctx
// cancels the in-flight HTTP call — this is what lets the repair pipeline
// abort long Sonarr enumerations when a user presses Stop.
//
// The call is bounded by arrReadTimeout (GET) or arrWriteTimeout: an Arr
// that accepts and never answers fails the call instead of holding it.
func (a *Arr) RequestCtx(ctx context.Context, method, endpoint string, payload any, res any) (*http.Response, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := arrWriteTimeout
	if method == http.MethodGet || method == http.MethodHead {
		timeout = arrReadTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	resp, err := a.requestWith(ctx, clientFor(method, a.TLSSkipVerify), method, endpoint, payload, res)
	if err != nil || resp == nil || res != nil || resp.Body == nil {
		// Failed, or the body was already decoded or drained.
		cancel()
		return resp, err
	}
	// The caller reads the body: the deadline ends when it closes it.
	resp.Body = &cancelOnClose{ReadCloser: resp.Body, cancel: cancel}
	return resp, nil
}

func (a *Arr) requestWith(ctx context.Context, client *request.Client, method, endpoint string, payload any, res any) (*http.Response, error) {
	if a.Token == "" || a.Host == "" {
		return nil, fmt.Errorf("arr not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	url, err := utils.JoinURL(a.Host, endpoint)
	if err != nil {
		return nil, err
	}

	var body io.Reader
	if payload != nil {
		data, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal payload: %w", err)
		}
		body = bytes.NewReader(data)
	}

	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", a.Token)

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}

	// Parse success result if provided. Read the body, then unmarshal: a
	// streaming decode of a full Sonarr series list costs quadratic
	// allocation. See request.DecodeJSON.
	if res != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		defer resp.Body.Close()
		if err := request.DecodeJSON(resp, res); err != nil && !errors.Is(err, io.EOF) {
			return resp, fmt.Errorf("failed to decode response: %w", err)
		}
	} else if res != nil {
		// Not decoded: callers that asked for a result only read the
		// status, so the body is drained and closed here.
		request.DrainAndClose(resp.Body)
	}

	return resp, nil
}

// StatusError is an Arr answer outside 2xx, for callers that must not read
// a refusal as an empty result or a done action.
type StatusError struct {
	Code   int
	Status string
	Body   string // the start of the answer, at most statusErrorBodyLimit bytes
}

const statusErrorBodyLimit = 512

func (e *StatusError) Error() string {
	status := e.Status
	if status == "" {
		status = fmt.Sprintf("%d", e.Code)
	}
	if e.Body == "" {
		return "arr answered " + status
	}
	return fmt.Sprintf("arr answered %s: %s", status, e.Body)
}

// statusErrorFrom returns a *StatusError for a non-2xx answer, or nil. It
// reads only the start of the body and leaves closing it to the caller.
func statusErrorFrom(resp *http.Response) error {
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	e := &StatusError{Code: resp.StatusCode, Status: resp.Status}
	if resp.Body != nil {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, statusErrorBodyLimit))
		e.Body = strings.TrimSpace(string(b))
	}
	return e
}

// requestOK is requestWith for callers that need the status: a non-2xx
// answer is a *StatusError, a 2xx is decoded into res when res is not nil,
// and the body is always closed.
func (a *Arr) requestOK(ctx context.Context, client *request.Client, method, endpoint string, payload any, res any) error {
	resp, err := a.requestWith(ctx, client, method, endpoint, payload, nil)
	if err != nil {
		return err
	}
	defer request.DrainAndClose(resp.Body)
	if err := statusErrorFrom(resp); err != nil {
		return err
	}
	if res != nil {
		if err := request.DecodeJSON(resp, res); err != nil && !errors.Is(err, io.EOF) {
			return fmt.Errorf("failed to decode response: %w", err)
		}
	}
	return nil
}

// requestCtxOK is requestOK with RequestCtx's client and deadline.
func (a *Arr) requestCtxOK(ctx context.Context, method, endpoint string, payload any, res any) error {
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := arrWriteTimeout
	if method == http.MethodGet || method == http.MethodHead {
		timeout = arrReadTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return a.requestOK(ctx, clientFor(method, a.TLSSkipVerify), method, endpoint, payload, res)
}

// Request is the no-context shim for legacy callers. Prefer RequestCtx for
// any code path that should be cancellable (repair, etc.).
func (a *Arr) Request(method, endpoint string, payload any, res any) (*http.Response, error) {
	return a.RequestCtx(context.Background(), method, endpoint, payload, res)
}

// Validate checks that the Arr answers its health endpoint with this API key.
// Its callers pass a URL taken from a download client's login, so a URL that
// checkClientURL refuses is not contacted. The result is reused for
// validateResultTTL, and concurrent calls for the same host and key share one
// request.
func (a *Arr) Validate() error {
	if a.Token == "" || a.Host == "" {
		return fmt.Errorf("arr not configured")
	}

	if utils.ValidateURL(a.Host) != nil {
		return fmt.Errorf("invalid arr host URL")
	}
	if err := checkClientURL(a.Host); err != nil {
		return err
	}
	key := validateKey{host: a.Host, token: a.Token, skipTLSVerify: a.TLSSkipVerify}
	_, err, _ := validateFlight.Do(fmt.Sprintf("%s\x00%s\x00%t", key.host, key.token, key.skipTLSVerify), func() (any, error) {
		if err, ok := cachedValidation(key); ok {
			return nil, err
		}
		err := a.checkHealth()
		cacheValidation(key, err)
		return nil, err
	})
	return err
}

func (a *Arr) checkHealth() error {
	resp, err := a.requestWith(context.Background(), getValidateClient(a.TLSSkipVerify), "GET", "/api/v3/health", nil, nil)
	if err != nil {
		return err
	}
	if resp.Body != nil {
		defer request.DrainAndClose(resp.Body)
	}
	// If response is not 200 or 404(this is the case for Lidarr, etc), return an error
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
		return fmt.Errorf("failed to validate arr %s: %s", a.Name, resp.Status)
	}
	return nil
}

type Storage struct {
	arrs   *xsync.Map[string, *Arr]
	logger zerolog.Logger
	sg     singleflight.Group
}

func (s *Storage) Cleanup() {
	s.arrs.Clear()
}

func NewStorage() *Storage {
	s := &Storage{
		logger: logger.New("arr"),
		arrs:   xsync.NewMap[string, *Arr](),
	}
	for _, a := range config.Get().Arrs {
		if a.Host == "" || a.Token == "" || a.Name == "" {
			continue // Skip if host or token is not set
		}
		name := a.Name
		as := New(name, a.Host, a.Token, a.SkipRepair, a.DownloadUncached, a.SelectedDebrid, a.Source)
		as.TLSSkipVerify = a.TLSSkipVerify
		if utils.ValidateURL(as.Host) != nil {
			continue
		}
		if as.TLSSkipVerify {
			s.logger.Warn().Str("arr", name).Msg("tls_skip_verify is on: certificates from this Arr are not checked")
		}
		s.arrs.Store(name, as)
	}
	return s
}

func (s *Storage) AddOrUpdate(arr *Arr) {
	if arr.Host == "" || arr.Token == "" || arr.Name == "" {
		return
	}

	// Check the host URL
	if utils.ValidateURL(arr.Host) != nil {
		return
	}
	s.arrs.Store(arr.Name, arr)
}

func (s *Storage) GetOrCreate(name string) *Arr {
	if name == "" {
		name = "uncategorized"
	}
	arr, exists := s.arrs.Load(name)
	if !exists {
		return New(name, "", "", false, nil, "", "manual")
	}
	return arr
}

func (s *Storage) Get(name string) *Arr {
	a, ok := s.arrs.Load(name)
	if !ok {
		return nil
	}
	return a
}

func (s *Storage) GetAll() []*Arr {
	arrs := make([]*Arr, 0, s.arrs.Size())
	s.arrs.Range(func(key string, value *Arr) bool {
		arrs = append(arrs, value)
		return true
	})
	return arrs
}

func (s *Storage) SyncToConfig() []config.Arr {
	cfg := config.Get()
	arrConfigs := make(map[string]config.Arr)
	// order is the config's order; the Settings page lists Arrs in it, so a
	// map's order would reshuffle the cards on every load.
	order := make([]string, 0, len(cfg.Arrs))
	for _, a := range cfg.Arrs {
		if a.Host == "" || a.Token == "" {
			continue // Skip empty arrs
		}
		if _, seen := arrConfigs[a.Name]; !seen {
			order = append(order, a.Name)
		}
		arrConfigs[a.Name] = a
	}
	var added []string

	s.arrs.Range(func(name string, arr *Arr) bool {
		exists, ok := arrConfigs[name]
		if ok {
			// Update existing arr config
			// Check if the host URL is valid
			if utils.ValidateURL(arr.Host) == nil {
				exists.Host = arr.Host
			}
			exists.Token = cmp.Or(exists.Token, arr.Token)
			exists.SkipRepair = arr.SkipRepair
			exists.DownloadUncached = arr.DownloadUncached
			exists.SelectedDebrid = arr.SelectedDebrid
			arrConfigs[name] = exists
		} else {
			// AddOrUpdate new arr config
			added = append(added, name)
			arrConfigs[name] = config.Arr{
				Name:             arr.Name,
				Host:             arr.Host,
				Token:            arr.Token,
				SkipRepair:       arr.SkipRepair,
				DownloadUncached: arr.DownloadUncached,
				SelectedDebrid:   arr.SelectedDebrid,
				Source:           string(arr.Source),
				TLSSkipVerify:    arr.TLSSkipVerify,
			}
		}
		return true
	})
	// Config order first, then Arrs only runtime storage knows (auto-detected
	// since the last save) by name.
	sort.Strings(added)
	arrs := make([]config.Arr, 0, len(arrConfigs))
	for _, name := range append(order, added...) {
		arrs = append(arrs, arrConfigs[name])
	}
	return arrs
}

// SyncFromConfig replaces runtime storage with a saved Arr list. previous is
// the list saved before this save: an Arr in it that arrs leaves out was
// deleted in Settings and is dropped, while an Arr only runtime storage knows
// (auto-detected since the last save) is kept.
func (s *Storage) SyncFromConfig(arrs, previous []config.Arr) {
	newMaps := xsync.NewMap[string, *Arr]()
	for _, a := range arrs {
		na := New(a.Name, a.Host, a.Token, a.SkipRepair, a.DownloadUncached, a.SelectedDebrid, a.Source)
		na.TLSSkipVerify = a.TLSSkipVerify
		newMaps.Store(a.Name, na)
	}
	wasSaved := make(map[string]bool, len(previous))
	for _, a := range previous {
		wasSaved[a.Name] = true
	}

	// AddOrUpdate or update arrs from config
	s.arrs.Range(func(name string, arr *Arr) bool {
		if ac, ok := newMaps.Load(name); ok {
			// Update existing arr with new config values.
			// Only preserve the resolved host from memory if the new host is invalid.
			if utils.ValidateURL(ac.Host) != nil {
				ac.Host = arr.Host
			}
			ac.Token = cmp.Or(ac.Token, arr.Token)
			newMaps.Store(name, ac)
		} else if !wasSaved[name] {
			newMaps.Store(name, arr)
		}
		return true
	})
	s.arrs = newMaps
}

// Monitor runs the queue clean-up for every Arr. owned answers whether a
// queue item's downloadId is one of decypharr's own downloads; see
// CleanupQueue.
func (s *Storage) Monitor(owned func(downloadID string) bool) {
	wg := sync.WaitGroup{}
	wg.Add(s.arrs.Size())
	s.arrs.Range(func(name string, arr *Arr) bool {
		// The cleanup runs inside Do, so a tick that lands while the last
		// one is still waiting on the arr joins it instead of stacking.
		go func() {
			defer wg.Done()
			_, _, _ = s.sg.Do(fmt.Sprintf("cleanup_%s", arr.Name), func() (any, error) {
				if err := arr.CleanupQueue(owned); err != nil {
					s.logger.Error().Err(err).Msgf("Failed to cleanup arr %s", arr.Name)
				}
				return nil, nil
			})
		}()
		return true
	})
	wg.Wait()
}

func (a *Arr) Refresh() error {
	payload := struct {
		Name string `json:"name"`
	}{
		Name: "RefreshMonitoredDownloads",
	}

	resp, err := a.Request(http.MethodPost, "api/v3/command", payload, nil)
	if err != nil {
		return err
	}
	if resp.Body != nil {
		defer resp.Body.Close()
	}
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("failed to refresh monitored downloads: %s", resp.Status)
	}
	return nil
}

func inferType(host, name string) Type {
	switch {
	case strings.Contains(host, "sonarr") || strings.Contains(name, "sonarr"):
		return Sonarr
	case strings.Contains(host, "radarr") || strings.Contains(name, "radarr"):
		return Radarr
	case strings.Contains(host, "lidarr") || strings.Contains(name, "lidarr"):
		return Lidarr
	case strings.Contains(host, "readarr") || strings.Contains(name, "readarr"):
		return Readarr
	default:
		return Others
	}
}
