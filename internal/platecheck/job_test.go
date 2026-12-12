// A vision result belongs to one job, with one initial layer check per job.
// A delayed response or repeated crossing must not stop or pause another print.
// Normal outcome tests do not replace jobs during inference or publishing,
// which can also hide the activity for a command already dispatched.
// Final verdicts alone cannot detect a timeout that arms an unsent stop
// or advertises a pause before dispatch.
package platecheck

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"bambu-mqtt-proxy/internal/printer"
)

func TestJobReplacementDuringInference(t *testing.T) {
	for _, phase := range []string{"startup", "layer"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFixture(t, "IDLE")
				store := printer.NewStore(f.s.printers)
				f.s.state = store
				store.Subscribe(f.s.observe)
				store.SetOnline("01S1", true)
				release := make(chan struct{})
				if phase == "startup" {
					f.client.hook = func() {
						if f.client.calls == 1 {
							<-release
						} else {
							f.client.result.PClear = .95
						}
					}
					store.Apply("01S1", []byte(`{"print":{"gcode_state":"IDLE"}}`))
					store.Apply("01S1", []byte(`{"print":{"gcode_state":"PREPARE"}}`))
				} else {
					f.client.result.PClear = .95
					f.client.layerResult = LayerResult{PAssessable: .9, PTangled: .9}
					f.client.layerHook = func() { <-release }
					store.Apply("01S1", []byte(`{"print":{"gcode_state":"RUNNING","layer_num":1}}`))
					store.Apply("01S1", []byte(`{"print":{"layer_num":2}}`))
				}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				go f.s.Run(ctx)
				synctest.Wait()
				store.Apply("01S1", []byte(`{"print":{"gcode_state":"FINISH","print_error":50348044}}`))
				store.Apply("01S1", []byte(`{"print":{"gcode_state":"PREPARE"}}`))
				if phase == "layer" {
					store.Apply("01S1", []byte(`{"print":{"gcode_state":"RUNNING","layer_num":0}}`))
				}
				close(release)
				synctest.Wait()
				if f.client.calls+f.client.layerCalls != 2 || f.commands.stops != 0 || f.commands.pauses != 0 || f.status() != "clear" || f.layer().State != "idle" || f.hasEvent("platecheck_failed") || f.hasEvent("platecheck_layer1_skipped") {
					t.Fatalf("checks=%d layer checks=%d stops=%d pauses=%d activity=%+v", f.client.calls, f.client.layerCalls, f.commands.stops, f.commands.pauses, f.activity.Recent("01S1"))
				}
			})
		})
	}
}

func TestJobReplacementDuringCommand(t *testing.T) {
	for _, tc := range []struct {
		kind string
		err  error
	}{
		{"platecheck_stop_requested", nil},
		{"platecheck_stop_failed", context.DeadlineExceeded},
		{"platecheck_layer1_pause_sent", nil},
		{"platecheck_layer1_pause_failed", context.DeadlineExceeded},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			f := newFixture(t, "IDLE")
			replace := func() {
				// Local commands have not yet returned a publish outcome.
				if f.commands.stops > 0 && f.status() != "checking" || f.commands.pauses > 0 && f.layer().State != "checking" {
					t.Errorf("verdict published before dispatch completed: %s, %s", f.status(), f.layer().State)
				}
				f.state.subscribe(printer.Event{Serial: "01S1", NewJob: true, Cur: reportDoc("PREPARE", 0, 0)})
			}
			if tc.kind == "platecheck_stop_requested" || tc.kind == "platecheck_stop_failed" {
				f.commands.stopHook, f.commands.stopErr = replace, tc.err
				f.event("PREPARE", 0, 0, "print_preparing")
			} else {
				f.commands.pauseHook, f.commands.pauseErr = replace, tc.err
				f.client.layerResult = LayerResult{PAssessable: .9, PTangled: .9}
				f.event("RUNNING", 1, 0)
				f.event("RUNNING", 2, 0, "first_layer_complete")
			}
			if f.countEvents(tc.kind) != 1 {
				t.Fatalf("activity = %+v", f.activity.Recent("01S1"))
			}
		})
	}
}

func TestPlateCommandDeadline(t *testing.T) {
	for _, phase := range []string{"startup", "layer"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFixture(t, "IDLE")
				var check context.Context
				f.s.frames = frameFunc(func(ctx context.Context, _ string, after time.Time) (Frame, error) {
					check = ctx
					return Frame{Captured: after.Add(time.Millisecond)}, nil
				})
				// Return a severe verdict just as the check expires.
				expire := func() { <-check.Done() }
				if phase == "startup" {
					f.client.hook = expire
					f.event("PREPARE", 0, 0, "print_preparing")
					f.event("RUNNING", 0, 0, "print_started")
					v := f.s.moduleState("01S1").(ModuleState)
					if v.State != "error" || v.Reason != "timeout" || f.commands.count() != 0 || f.countEvents("platecheck_failed") != 1 {
						t.Fatalf("startup = %+v, stops = %d", v, f.commands.count())
					}
				} else {
					f.client.layerHook = expire
					f.client.layerResult = LayerResult{PAssessable: .9, PTangled: .9}
					f.event("RUNNING", 1, 0)
					f.event("RUNNING", 2, 0, "first_layer_complete")
					if v := f.layer(); v.State != "error" || v.Reason != "timeout" || v.Pause != "" || f.commands.pauses != 0 || f.countEvents("platecheck_layer1_skipped") != 1 {
						t.Fatalf("layer = %+v, pauses = %d", v, f.commands.pauses)
					}
				}
			})
		})
	}
}

func TestRepeatedLayerCrossing(t *testing.T) {
	f := newFixture(t, "RUNNING")
	f.client.layerResult = LayerResult{PAssessable: .9, PTangled: .9}
	for range 2 {
		f.event("RUNNING", 1, 0)
		f.event("RUNNING", 2, 0, "first_layer_complete")
	}
	if f.client.layerCalls != 1 || f.commands.pauses != 1 {
		t.Fatalf("layer checks=%d pauses=%d", f.client.layerCalls, f.commands.pauses)
	}
}
