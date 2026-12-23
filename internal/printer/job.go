package printer

import "time"

// Print outcomes of View.Outcome.
const (
	outcomeFinished  = "finished"
	outcomeCancelled = "cancelled"
	outcomeFailed    = "failed"
)

// jobTrack remembers facts that the printer clears from its reports: the
// user-cancel code disappears seconds after a cancelled print ends.
type jobTrack struct {
	// state is the last reported gcode_state; empty before the first one.
	state string
	// startedAt is when the proxy saw the job begin; zero when it did not.
	startedAt time.Time
	// outcome is an outcome constant, or empty while a print runs or when the result is unknown.
	outcome string
	// endedAt is when the proxy first saw the ended state; zero while no print has ended.
	endedAt time.Time
	// endSeen is false when the print ended before the proxy saw this printer.
	endSeen bool
}

// next applies one merged report received at now.
func (j jobTrack) next(prev, cur Doc, now time.Time) jobTrack {
	state, ok := cur.GcodeState()
	if !ok || state == "" {
		return j
	}
	// before is the last known state, even across a report without one.
	before := j.state
	j.state = state
	if NewJob(prev, cur) {
		j.startedAt = now
	}
	switch state {
	case "FINISH", "FAILED":
	case "IDLE":
		return jobTrack{state: state}
	default:
		return jobTrack{state: state, startedAt: j.startedAt}
	}
	// code still carries the user-cancel marker only briefly after the end.
	code, _ := cur.PrintError()
	if state != before {
		j.endedAt, j.endSeen = now, before != ""
		// progress separates a completed print from a stop that reports FINISH.
		progress, _ := cur.Progress()
		switch {
		case state == "FINISH" && (j.endSeen || progress >= 100):
			j.outcome = outcomeFinished
		case state == "FAILED" && (j.endSeen || code != 0):
			j.outcome = outcomeFailed
		default:
			j.outcome = ""
		}
	}
	if isCancelCode(code) {
		j.outcome = outcomeCancelled
	}
	return j
}

// apply adds the remembered job facts to a display projection.
func (j jobTrack) apply(v *View) {
	v.Outcome = nullable(j.outcome)
	if v.StartedAt == nil {
		v.StartedAt = timestamp(j.startedAt)
	}
	if j.endSeen {
		v.EndedAt = timestamp(j.endedAt)
	} else {
		v.EndedBefore = timestamp(j.endedAt)
	}
}

// timestamp formats a set time as RFC3339 UTC, or nil when it is zero.
func timestamp(t time.Time) *string {
	if t.IsZero() {
		return nil
	}
	return new(t.UTC().Format(time.RFC3339))
}
