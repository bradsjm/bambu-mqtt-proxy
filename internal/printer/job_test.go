// These tests protect the remembered print result. The printer clears its
// user-cancel code and progress seconds after a print ends, so a result read
// only from the current report turns a cancelled print into a failed or
// finished one. TestEventReplay covers activity kinds, not the displayed state.
package printer

import (
	"testing"
	"testing/synctest"
	"time"

	"bambu-mqtt-proxy/internal/config"
)

// text reads an optional view field, with "-" for null.
func text(s *string) string {
	if s == nil {
		return "-"
	}
	return *s
}

func TestPrintResult(t *testing.T) {
	// step is one report and the result expected after it. The fake clock
	// starts at 2000-01-01T00:00:00Z and advances one minute per report.
	type step struct{ report, outcome, started, ended, endedBefore string }
	for name, steps := range map[string][]step{
		"cancel survives cleared code and reconnect": {
			{`"gcode_state":"IDLE"`, "-", "-", "-", "-"},
			{`"gcode_state":"PREPARE"`, "-", "2000-01-01T00:01:00Z", "-", "-"},
			{`"gcode_state":"RUNNING"`, "-", "2000-01-01T00:01:00Z", "-", "-"},
			{`"gcode_state":"FAILED","print_error":50348044`, "cancelled", "2000-01-01T00:01:00Z", "2000-01-01T00:03:00Z", "-"},
			{`"print_error":0,"mc_percent":0`, "cancelled", "2000-01-01T00:01:00Z", "2000-01-01T00:03:00Z", "-"},
			{`"msg":0,"gcode_state":"FAILED","print_error":0`, "cancelled", "2000-01-01T00:01:00Z", "2000-01-01T00:03:00Z", "-"},
			{`"gcode_state":"RUNNING"`, "-", "2000-01-01T00:06:00Z", "-", "-"},
		},
		"stop reported as FINISH": {
			{`"gcode_state":"RUNNING"`, "-", "-", "-", "-"},
			{`"gcode_state":"FINISH","print_error":50348044`, "cancelled", "-", "2000-01-01T00:01:00Z", "-"},
			{`"print_error":0`, "cancelled", "-", "2000-01-01T00:01:00Z", "-"},
		},
		"cancel code after the state": {
			{`"gcode_state":"RUNNING"`, "-", "-", "-", "-"},
			{`"gcode_state":"FAILED"`, "failed", "-", "2000-01-01T00:01:00Z", "-"},
			{`"print_error":50348044`, "cancelled", "-", "2000-01-01T00:01:00Z", "-"},
		},
		"failure": {
			{`"gcode_state":"RUNNING","gcode_start_time":"946600000"`, "-", "1999-12-31T00:26:40Z", "-", "-"},
			{`"gcode_state":"FAILED","print_error":50364419`, "failed", "1999-12-31T00:26:40Z", "2000-01-01T00:01:00Z", "-"},
		},
		"finished before the proxy": {
			{`"gcode_state":"FINISH","mc_percent":100`, "finished", "-", "-", "2000-01-01T00:00:00Z"},
			{`"gcode_state":"IDLE"`, "-", "-", "-", "-"},
		},
		"unknown result before the proxy": {
			{`"gcode_state":"FAILED","print_error":0`, "-", "-", "-", "2000-01-01T00:00:00Z"},
		},
		"stopped FINISH before the proxy": {
			{`"gcode_state":"FINISH","mc_percent":0`, "-", "-", "-", "2000-01-01T00:00:00Z"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := NewStore([]config.Printer{{Serial: "S1"}})
				for i, st := range steps {
					s.Apply("S1", []byte(`{"print":{`+st.report+`}}`))
					v, _ := s.View("S1")
					got := step{st.report, text(v.Outcome), text(v.StartedAt), text(v.EndedAt), text(v.EndedBefore)}
					if got != st {
						t.Fatalf("report %d:\n got %+v\nwant %+v", i, got, st)
					}
					time.Sleep(time.Minute) // Advances only the synctest clock.
				}
			})
		})
	}
}
