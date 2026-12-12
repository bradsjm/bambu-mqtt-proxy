// Only currently eligible inspections may upload a frame or report an outcome.
// A late frame, response or cancellation can escape an earlier eligibility check.
// Per-print cancellation must not hide a terminal account response. The
// new-print test covers only a successful response after job replacement.
package detection

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// delayedCamera can deliver a frame even if the inspection was just canceled.
type delayedCamera struct {
	etFrames
	waiting chan context.Context
	release chan bool
}

func (f *delayedCamera) WaitFrame(serial string, ctx context.Context, after uint64, timeout time.Duration) (Frame, bool) {
	if f.waiting == nil {
		<-ctx.Done()
		return Frame{}, false
	}
	f.waiting <- ctx
	f.waiting = nil
	if !<-f.release {
		return Frame{}, false
	}
	return f.etFrames.WaitFrame(serial, ctx, after, timeout)
}

func TestInspectionInvalidatedDuringFrameWait(t *testing.T) {
	for _, change := range []string{"pause", "disconnect", "replace", "disable", "suspend", "resume"} {
		t.Run(change, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newEtWorld(t)
				waiting := make(chan context.Context)
				release := make(chan bool)
				w.engine.frames = &delayedCamera{waiting: waiting, release: release}
				w.startSession(1, 3)
				w.run(t)
				ctx := <-waiting
				switch change {
				case "pause":
					w.report("PAUSED", 3)
				case "disconnect":
					w.store.SetOnline("S1", false)
				case "replace":
					w.report("PREPARE", 0)
					w.report("RUNNING", 0)
				case "disable":
					if _, err := w.engine.SetDetectionEnabled("S1", false, "1"); err != nil {
						t.Error(err)
					}
				case "suspend":
					w.engine.suspend("account limit", errors.New("limit"))
				case "resume":
					w.report("PAUSE", 3)
					w.report("RUNNING", 3)
				}
				if ctx.Err() != context.Canceled {
					t.Error("frame wait not canceled")
				}
				release <- change != "resume"
				synctest.Wait()
				if calls, _ := w.client.counts(); calls != 0 || w.status().Processing || hasActivityKind(w.activity.Recent("S1"), "ai_degraded") {
					t.Fatalf("uploads=%d status=%+v activity=%+v", calls, w.status(), w.activity.Recent("S1"))
				}
			})
		})
	}
}

func TestInspectionInvalidatedDuringUpload(t *testing.T) {
	for _, outcome := range []string{"success", "cancel", "account"} {
		synctest.Test(t, func(t *testing.T) {
			w := newEtWorld(t)
			release := make(chan struct{})
			w.client.process = func(int) (Result, error) {
				<-release
				switch outcome {
				case "account":
					return Result{}, &APIError{Type: "OE_INVALID_API_KEY", Status: 403}
				case "cancel":
					return Result{}, context.Canceled
				}
				return Result{PrintQuality: 1, WarningSuggested: true, PauseSuggested: true}, nil
			}
			w.startSession(1, 3)
			w.run(t)
			synctest.Wait()
			w.store.SetOnline("S1", false)
			close(release)
			synctest.Wait()
			if suspended, _ := w.engine.AccountSuspended(); suspended != (outcome == "account") {
				t.Errorf("outcome=%s, account suspended=%t", outcome, suspended)
			}
			if calls, _ := w.client.counts(); calls != 1 || w.status().Processing || w.status().Quality != 0 || w.control.count() != 0 || hasActivityKind(w.activity.Recent("S1"), "ai_warning") || hasActivityKind(w.activity.Recent("S1"), "ai_degraded") {
				t.Fatalf("uploads=%d status=%+v activity=%+v", calls, w.status(), w.activity.Recent("S1"))
			}
		})
	}
}
