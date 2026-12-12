package notification

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"bambu-mqtt-proxy/internal/activity"
	"bambu-mqtt-proxy/internal/camera"
	"bambu-mqtt-proxy/internal/config"
	"bambu-mqtt-proxy/internal/printer"
)

// batchWindow is how long delivery gathers further events after the first one before building one message per printer.
const batchWindow = 2 * time.Second

// event is one queued activity entry reduced to what delivery needs.
// pause marks print_paused entries, which notify only when the printer's
// final state carries an active problem.
type event struct {
	// serial identifies the affected printer.
	serial string
	// at anchors the batch to the recorded activity, not its dequeue time.
	at time.Time
	// summary holds the operator message.
	summary string
	// pause qualifies a pause against active problems.
	pause bool
}

// StateSource reads the core printer view.
type StateSource interface {
	View(string) (printer.View, bool)
}

// Service turns recorded activity into best-effort notifications: dropped queues and failed deliveries are logged, never fatal.
type Service struct {
	// names holds configured notification titles.
	names map[string]string
	// cfg holds delivery credentials.
	cfg Settings
	// state reads the core printer view.
	state StateSource
	// logger reports drops and delivery failures.
	logger *slog.Logger
	// events bounds pending activity entries to sixteen.
	events chan event

	// send and snapshot are seams for package tests. send defaults to Send; snapshot is nil without a camera manager.
	send func(context.Context, Settings, string, string, []byte) error
	// snapshot fetches a web-camera frame; nil when cameras are disabled.
	snapshot func(ctx context.Context, serial string) (*camera.Frame, camera.Status)
}

// New builds a service for one notification configuration.
func New(cfg Settings, printers []config.Printer, state StateSource, cameras *camera.Manager, logger *slog.Logger) *Service {
	s := &Service{
		cfg:    cfg,
		state:  state,
		logger: logger,
		events: make(chan event, 16),
	}
	s.names = make(map[string]string, len(printers))
	for _, p := range printers {
		s.names[p.Serial] = p.Name
	}
	s.send = Send
	if cameras != nil {
		s.snapshot = cameras.SnapshotContext
	}
	return s
}

// Observe queues one newly recorded entry.
func (s *Service) Observe(serial string, e activity.Entry) {
	summary := eventSummary(e)
	if summary == "" {
		return
	}
	// Preserve the record time even if the queue is busy.
	ev := event{serial: serial, at: e.Time, summary: summary, pause: e.Kind == "print_paused"}
	select {
	case s.events <- ev:
	default:
		s.logger.Warn("notification dropped; no retry", "serial", serial, "kind", e.Kind, "error", errors.New("activity queue full"))
	}
}

// Run combines each printer's events in a two-second window and delivers them with one worker.
func (s *Service) Run(ctx context.Context) error {
	// A bounded handoff keeps snapshot and Pushover waits off the activity path.
	type message struct {
		// serial selects the title and camera.
		serial string
		// body freezes eligibility and the printer view at the batch deadline.
		body string
	}
	// Limit pending deliveries even while a sender is blocked.
	ready := make(chan message, cap(s.events))
	// Join the worker on cancellation, including any in-flight delivery.
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Each nonempty batch belongs to a single printer.
		for batch := range ready {
			s.deliverBatch(ctx, batch.serial, batch.body)
		}
	}()

	// The first event in each pending batch sets its fixed deadline.
	pending := make(map[string][]event)
	// Keep the earliest timestamp first even when callbacks run out of order.
	add := func(ev event) {
		// Most events append without moving any earlier events.
		batch := pending[ev.serial]
		// Preserve arrival order for identical timestamps.
		i := len(batch)
		for i > 0 && ev.at.Before(batch[i-1].at) {
			i--
		}
		pending[ev.serial] = slices.Insert(batch, i, ev)
	}

	// Reuse one timer across all printers.
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	// A nil wake channel disables the timer when there are no batches.
	var wake <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			close(ready)
			<-done
			return nil
		// Compare the recorded timestamp even if a timer is also ready.
		case ev := <-s.events:
			add(ev)
		case <-wake:
		}
		// Include events already queued at the cutoff before expiring windows.
		now := time.Now()
		for range len(s.events) {
			add(<-s.events)
		}
		// Schedule the earliest deadline that has not passed.
		var next time.Time
		// Each printer's window expires independently.
		for serial, batch := range pending {
			// Drain all expired windows before scheduling the next one.
			for len(batch) > 0 {
				// A window is half open: an event at the deadline starts the next.
				deadline := batch[0].at.Add(batchWindow)
				if deadline.After(now) {
					if next.IsZero() || deadline.Before(next) {
						next = deadline
					}
					break
				}
				// End this window before any later events already queued.
				end := 1
				for end < len(batch) && batch[end].at.Before(deadline) {
					end++
				}
				// Resolve the job and active problems before any network wait.
				body := s.batchBody(serial, batch[:end])
				if body != "" {
					select {
					case ready <- message{serial, body}:
					default:
						s.logger.Warn("notification dropped; no retry", "serial", serial, "error", errors.New("delivery queue full"))
					}
				}
				batch = batch[end:]
			}
			if len(batch) == 0 {
				delete(pending, serial)
			} else {
				pending[serial] = batch
			}
		}
		wake = nil
		if !next.IsZero() {
			timer.Reset(time.Until(next))
			wake = timer.C
		}
	}
}

// batchBody formats one expired window from the state at that point.
func (s *Service) batchBody(serial string, evs []event) string {
	// Use one view for both the job name and all problems.
	view, ok := s.state.View(serial)
	// problems and filename come from one view; an unknown printer has neither.
	var problems []printer.Problem
	filename := ""
	if ok {
		problems = view.Problems
		if view.JobName != nil {
			filename = *view.JobName
		}
	}
	lines := problemLines(problems)

	// Distinct summaries in activity order; an unqualified pause contributes only when the final state carries a problem.
	summaries := make([]string, 0, len(evs))
	for _, ev := range evs {
		if ev.pause && len(lines) == 0 {
			continue
		}
		if !slices.Contains(summaries, ev.summary) {
			summaries = append(summaries, ev.summary)
		}
	}
	if len(summaries) == 0 {
		return "" // A batch holding only an unqualified pause is silent.
	}

	// Assemble only the eligible summaries.
	var b strings.Builder
	for _, summary := range summaries {
		b.WriteString(summary)
		b.WriteString("\n")
	}
	if filename != "" {
		b.WriteString("File: " + filename + "\n")
	}
	for _, line := range lines {
		b.WriteString(line)
		b.WriteString("\n")
	}

	return b.String()
}

// deliverBatch attaches a snapshot and sends one already-qualified message.
func (s *Service) deliverBatch(ctx context.Context, serial, body string) {
	if ctx.Err() != nil || body == "" {
		return
	}
	// Fall back to the serial for unnamed printers.
	title := s.names[serial]
	if title == "" {
		title = serial
	}
	// Attach a camera image only when one is available.
	var jpeg []byte
	if s.snapshot != nil {
		snapCtx, cancelSnap := context.WithTimeout(ctx, 10*time.Second)
		frame, status := s.snapshot(snapCtx, serial)
		cancelSnap()
		if status == camera.StatusOK && frame != nil {
			jpeg = frame.JPEG
		}
	}
	sendCtx, cancelSend := context.WithTimeout(ctx, 20*time.Second)
	err := s.send(sendCtx, s.cfg, title, body, jpeg)
	cancelSend()
	if err != nil {
		s.logger.Warn("notification delivery failed; no retry", "serial", serial, "error", err)
	}
}

// eventSummary maps an activity entry to its notification summary; empty means the kind never notifies.
func eventSummary(e activity.Entry) string {
	switch e.Kind {
	case "print_finished":
		return "Print finished"
	case "first_layer_complete":
		return "First layer complete"
	case "print_failed":
		return "Print failed"
	case "print_cancelled":
		return "Print cancelled"
	case "print_stopped":
		return "Print stopped before finishing"
	case "printer_problem":
		switch e.Severity {
		case activity.Warning:
			return "Printer warning"
		case activity.Error:
			return "Printer error"
		}
		return ""
	// Message-bearing kinds: the recording module owns the operator text.
	case "ai_warning", "ai_pause_sent", "ai_pause_failed", "ai_pause_unconfirmed",
		"platecheck_stop_requested", "platecheck_stop_failed", "platecheck_stop_unconfirmed",
		"platecheck_layer1_warning", "platecheck_layer1_pause_sent",
		"platecheck_layer1_pause_failed", "platecheck_layer1_pause_unconfirmed":
		return e.Message
	case "print_paused":
		return "Print paused"
	default:
		return ""
	}
}

// problemLines renders one `<message> (<codes>)` line per error or warning problem.
func problemLines(problems []printer.Problem) []string {
	var lines []string
	for _, problem := range problems {
		if problem.Severity != "error" && problem.Severity != "warning" {
			continue
		}
		// codes preserves the projector's constituent order.
		codes := make([]string, 0, len(problem.Codes))
		for _, code := range problem.Codes {
			codes = append(codes, code.Code)
		}
		lines = append(lines, problem.Message+" ("+strings.Join(codes, ", ")+")")
	}
	return lines
}
