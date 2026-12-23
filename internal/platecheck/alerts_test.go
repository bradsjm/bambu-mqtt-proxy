// This test protects which check outcomes reach the wall's alert list. A failed
// automatic stop must show during its print, and must not mark the printer for
// days after that print has ended. The display tests cover only panel rows.
package platecheck

import (
	"slices"
	"testing"
)

func TestAlertsFollowThePrint(t *testing.T) {
	for _, tc := range []struct {
		status     ModuleState
		gcodeState string
		want       []string
	}{
		{ModuleState{State: "stop_failed"}, "RUNNING", []string{"error"}},
		{ModuleState{State: "stop_failed"}, "FINISH", nil},
		{ModuleState{State: "stop_unconfirmed"}, "RUNNING", []string{"error"}},
		{ModuleState{State: "stop_requested"}, "PREPARE", []string{"warning"}},
		{ModuleState{State: "stopped"}, "FAILED", []string{"warning"}},
		{ModuleState{State: "clear", FirstLayer: FirstLayerState{State: "warning"}}, "RUNNING", []string{"warning"}},
		{ModuleState{State: "clear", FirstLayer: FirstLayerState{State: "warning"}}, "FINISH", nil},
		{ModuleState{State: "clear", FirstLayer: FirstLayerState{State: "pause", Pause: "failed"}}, "RUNNING", []string{"error"}},
		{ModuleState{State: "clear", FirstLayer: FirstLayerState{State: "pause", Pause: "unconfirmed"}}, "RUNNING", []string{"error"}},
		{ModuleState{State: "clear", FirstLayer: FirstLayerState{State: "pause", Pause: "confirmed"}}, "PAUSE", []string{"warning"}},
		{ModuleState{State: "clear", FirstLayer: FirstLayerState{State: "pause", Pause: "confirmed"}}, "RUNNING", nil},
		{ModuleState{State: "clear", FirstLayer: FirstLayerState{State: "passed"}}, "RUNNING", nil},
	} {
		var got []string
		for _, a := range alerts(tc.status, tc.gcodeState) {
			got = append(got, a.Severity)
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s/%s/%s during %s: severities %v, want %v", tc.status.State, tc.status.FirstLayer.State, tc.status.FirstLayer.Pause, tc.gcodeState, got, tc.want)
		}
	}
}
