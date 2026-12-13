package storage

import (
	"errors"
	"fmt"
	"time"

	json "github.com/bytedance/sonic"
	"github.com/sirrobot01/appendstore"
)

// Par2RepairState is the per-nzbID backoff/terminal-failure state that gates
// automatic PAR2 repair re-enqueue (see pkg/manager.Par2Repair.Enqueue).
// Distinct from Par2RepairAttempt (the append-only history log): this is one
// mutable record per nzbID, updated after every attempt, that only the
// automatic-trigger path consults - a manual "repair now" (Par2Repair.RunNow)
// never checks it, matching "manual always overrides".
type Par2RepairState struct {
	NzbID        string    `json:"nzb_id"`
	LastAttempt  time.Time `json:"last_attempt"`
	AttemptCount int       `json:"attempt_count"`
	// SuspectCount counts the suspect failures (see
	// pkg/manager.par2FailureClass.suspect) among those attempts. Only it
	// decides when a recurring suspect failure turns terminal: counting
	// every failure let two timeouts make the first suspect one terminal.
	SuspectCount int    `json:"suspect_count,omitempty"`
	LastError    string `json:"last_error,omitempty"`

	// UnconfirmedFile and UnconfirmedCount track consecutive attempts that
	// ended withholding patches because posted file UnconfirmedFile's
	// pairing with its PAR2 file could not be confirmed by a read (see
	// pkg/manager.par2UnconfirmedPairing). A different file or any other
	// outcome starts the count again; at the limit the outcome is terminal.
	UnconfirmedFile  string `json:"unconfirmed_file,omitempty"`
	UnconfirmedCount int    `json:"unconfirmed_count,omitempty"`

	// ShortfallReason, ShortfallCount and ShortfallSince track consecutive
	// attempts that ended on the same transient PAR2 shortfall (PAR2 fetches
	// that failed without a 430; see pkg/manager.par2TransportShortfall), and
	// when the first of them ran. A different shortfall or any other outcome
	// starts the count again; at the limit, once the streak is old enough,
	// the outcome is terminal.
	ShortfallReason string    `json:"shortfall_reason,omitempty"`
	ShortfallCount  int       `json:"shortfall_count,omitempty"`
	ShortfallSince  time.Time `json:"shortfall_since,omitempty"`

	// Terminal, once true, means the last failure was classified as one no
	// amount of retrying can fix on its own (see
	// pkg/manager.classifyPar2Failure) - the automatic path stops
	// re-enqueuing entirely until a manual repair-now (which re-evaluates
	// from scratch) changes this.
	Terminal       bool   `json:"terminal,omitempty"`
	TerminalReason string `json:"terminal_reason,omitempty"`

	// DeadSegmentsDiscovered is the total count of distinct dead (unrecoverable)
	// slices the repair engine found across all rounds of the most recent
	// attempt - independent of, and typically larger than, the playback-time
	// RecordDead count, since the repair engine probes far more of the file.
	DeadSegmentsDiscovered int `json:"dead_segments_discovered,omitempty"`

	// NextRetryAt is the earliest time the automatic path may re-enqueue
	// after a transient failure (exponential backoff). Zero means no backoff
	// in effect (never attempted, or the last attempt succeeded).
	NextRetryAt time.Time `json:"next_retry_at,omitempty"`
}

func (s *Storage) SavePar2RepairState(st *Par2RepairState) error {
	if st == nil || st.NzbID == "" {
		return fmt.Errorf("par2 repair state is missing nzb_id")
	}
	data, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return s.par2RepairState.Put(st.NzbID, data, nil)
}

// GetPar2RepairState returns nzbID's persisted state. Like GetEntryHealth
// and friends elsewhere in this package, any error (including "no such
// key" - there is no exported not-found sentinel to distinguish it from a
// real I/O error) means the caller should treat this as "no state yet" -
// the common case for a first attempt.
func (s *Storage) GetPar2RepairState(nzbID string) (*Par2RepairState, error) {
	if nzbID == "" {
		return nil, fmt.Errorf("nzb_id is empty")
	}
	data, err := s.par2RepairState.Get(nzbID)
	if err != nil {
		return nil, err
	}
	var st Par2RepairState
	if err := json.Unmarshal(data, &st); err != nil {
		return nil, err
	}
	if st.NzbID == "" {
		st.NzbID = nzbID
	}
	return &st, nil
}

// DeletePar2RepairState removes nzbID's persisted state. A state that was
// never saved is already gone, not a failure.
func (s *Storage) DeletePar2RepairState(nzbID string) error {
	if nzbID == "" {
		return nil
	}
	if err := s.par2RepairState.Delete(nzbID); err != nil && !errors.Is(err, appendstore.ErrKeyNotFound) {
		return err
	}
	return nil
}
