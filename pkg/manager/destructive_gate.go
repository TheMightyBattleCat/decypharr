package manager

import "github.com/rs/zerolog"

// What held a destructive action back (destructiveVerdict.refusedBy).
const (
	gateRefusedHold      = "post-restore hold"
	gateRefusedCheckOnly = "check-only"
	gateRefusedRegrab    = "regrab guard"
)

// destructiveRequest describes one delete, blocklist or re-grab about to run.
// Each path asks for the checks it has always had; the gate only puts them
// in one place, in one order, with one log line.
type destructiveRequest struct {
	// action names the path in the log ("webhook teardown").
	action string
	// target and file name what is acted on, for the log only.
	target, file string
	// checkOnly makes Auto-repair off (check-only mode) hold the action
	// back. Only the automatic repair paths that follow the setting set it;
	// a user's press and the mirror of an Arr's own delete do not.
	checkOnly bool
	// autoRepair is the Auto-repair value the caller resolved (a sweep's
	// per-run override, or the setting). Read only with checkOnly.
	autoRepair bool
	// regrab, when set, consults the regrab guard last, so a hold or
	// check-only refusal never counts as an attempt.
	regrab *regrabRequest
	// quiet logs a hold refusal at trace: for callers asked once per entry
	// or once per tick.
	quiet bool
}

// regrabRequest is one regrab-guard check: checkAndRecord records the
// attempt when it is allowed.
type regrabRequest struct {
	guard     *regrabGuard
	identity  string
	entryName string
}

// destructiveVerdict is the gate's answer.
type destructiveVerdict struct {
	// refusedBy is one of the gateRefused* values, or "" when the action
	// may run.
	refusedBy string
	// reason is the regrab guard's reason when it refused.
	reason string
	// firstTrip is true on the call that tripped the regrab guard; the
	// caller marks the entry for manual action then.
	firstTrip bool
}

func (v destructiveVerdict) allowed() bool { return v.refusedBy == "" }

// destructiveGate reports whether a destructive action may run now. The
// checks run in this order and the first refusal wins: the post-restore hold
// (always), check-only (req.checkOnly), the regrab guard (req.regrab).
// Claims are not part of it: each path keeps its own claim, taken for its
// own lifetime. A refusal is logged once here: the hold at warn (trace when
// quiet), the guard at warn on its first trip and at debug after. Check-only
// is the configured state of a health-check sweep, so it is not logged.
func (m *Manager) destructiveGate(req destructiveRequest) destructiveVerdict {
	var v destructiveVerdict
	switch {
	case m.PostRestoreHold():
		v.refusedBy = gateRefusedHold
	case req.checkOnly && !req.autoRepair:
		v.refusedBy = gateRefusedCheckOnly
		return v
	case req.regrab != nil:
		ok, reason, firstTrip := req.regrab.guard.checkAndRecord(req.regrab.identity, req.regrab.entryName)
		if ok {
			return v
		}
		v.refusedBy, v.reason, v.firstTrip = gateRefusedRegrab, reason, firstTrip
	default:
		return v
	}

	log := zerolog.Nop()
	if m != nil {
		log = m.logger
	}
	var evt *zerolog.Event
	switch {
	case v.refusedBy == gateRefusedHold && req.quiet:
		evt = log.Trace()
	case v.refusedBy == gateRefusedRegrab && !v.firstTrip:
		evt = log.Debug()
	default:
		evt = log.Warn()
	}
	evt = evt.Str("action", req.action).Str("refused_by", v.refusedBy)
	if req.target != "" {
		evt = evt.Str("target", req.target)
	}
	if req.file != "" {
		evt = evt.Str("file", req.file)
	}
	if v.reason != "" {
		evt = evt.Str("reason", v.reason)
	}
	msg := "Destructive action held back"
	if v.refusedBy == gateRefusedRegrab {
		msg = "Destructive action held back: every re-grab candidate so far shares the same missing articles"
	}
	evt.Msg(msg)
	return v
}
