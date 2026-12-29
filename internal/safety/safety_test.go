// These tests protect one fleet response per over-limit episode. A slow stop
// must not delay another action. The latch test alone uses immediate replies.
// The alert test protects the wall alert, which must outlast the hot reading
// and end with the next print.
package safety

import (
	"bambu-mqtt-proxy/internal/config"
	"bambu-mqtt-proxy/internal/notification"
	"bambu-mqtt-proxy/internal/pandabreath"
	"bambu-mqtt-proxy/internal/pandapwr"
	"bambu-mqtt-proxy/internal/printer"
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// chamberProbe controls accessory presence and its retained value.
type chamberProbe struct {
	// value is the current chamber temperature.
	value float64
	// known controls reading presence.
	known bool
}

// Chamber returns the test accessory reading.
func (c *chamberProbe) Chamber(string) (float64, time.Time, bool) {
	return c.value, time.Time{}, c.known
}

type stopFunc func(string) error

func (f stopFunc) Stop(serial string) error { return f(serial) }

func TestConcurrentTrips(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		printers := []config.Printer{
			{Serial: "S1", Settings: map[string]any{pandapwr.AddressKey: "plug1"}},
			{Serial: "S2", Settings: map[string]any{pandapwr.AddressKey: "plug2"}},
		}
		state := printer.NewStore(printers)
		var mu sync.Mutex
		calls := map[string]int{}
		record := func(target string) {
			mu.Lock()
			defer mu.Unlock()
			calls[target]++
		}
		release := make(chan struct{})
		stop := stopFunc(func(serial string) error {
			record(serial)
			if serial == "S1" {
				<-release
			}
			return errors.New("stop-" + serial)
		})
		s := New(printers, state, nil, stop, nil, notification.Settings{}, slog.New(slog.DiscardHandler))
		s.powerOff = func(_ context.Context, address string) error {
			record(address)
			return errors.New("off-" + address)
		}
		s.send = func(_ context.Context, _ notification.Settings, title, body string) error {
			for _, p := range printers {
				if strings.Contains(title, p.Serial) {
					record("alert-" + p.Serial)
					if !strings.Contains(body, "off-"+p.Setting(pandapwr.AddressKey)) {
						t.Errorf("alert %q missing plug error: %q", title, body)
					}
				}
				if !strings.Contains(body, "stop-"+p.Serial) {
					t.Errorf("alert %q missing stop error for %s: %q", title, p.Serial, body)
				}
			}
			return nil
		}
		for _, p := range printers {
			state.Apply(p.Serial, []byte(`{"print":{"nozzle_temper":380}}`))
			state.SetOnline(p.Serial, true)
			s.check(t.Context(), p)
			s.check(t.Context(), p)
		}
		synctest.Wait()
		mu.Lock()
		if calls["S1"] != 2 || calls["S2"] != 2 || calls["plug1"] != 1 || calls["plug2"] != 1 || len(calls) != 4 {
			t.Errorf("while S1 is blocked: %v", calls)
		}
		mu.Unlock()
		close(release)
		s.responses.Wait()
		if calls["alert-S1"] != 1 || calls["alert-S2"] != 1 {
			t.Errorf("want one alert per trip, got %v", calls)
		}
	})
}

// TestAlertLastsUntilNextPrint fails if cooling clears the alert, a new print
// keeps it, or a response that ends after the new print brings it back.
func TestAlertLastsUntilNextPrint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		printers := []config.Printer{{Serial: "S1", Model: "P1S"}, {Serial: "S2", Model: "P1S"}}
		state := printer.NewStore(printers)
		release := make(chan struct{})
		s := New(printers, state, nil, stopFunc(func(string) error { <-release; return nil }), nil, notification.Settings{}, slog.New(slog.DiscardHandler))
		s.send = func(context.Context, notification.Settings, string, string) error { return nil }
		shown := func(want string) {
			t.Helper()
			got := ""
			for _, p := range printers {
				if d := s.Display(p.Serial); d != nil {
					got += p.Serial + ":" + d.Alerts[0].Severity + " "
				}
			}
			if got != want {
				t.Fatalf("alerts = %q, want %q", got, want)
			}
		}
		report := func(body string) {
			state.Apply("S1", []byte(`{"print":{`+body+`}}`))
			s.check(t.Context(), printers[0])
			synctest.Wait()
		}
		state.SetOnline("S1", true)
		report(`"gcode_state":"RUNNING","nozzle_temper":330,"bed_temper":60`)
		shown("S1:error ")
		report(`"gcode_state":"FAILED","nozzle_temper":100`)
		shown("S1:error ")
		report(`"gcode_state":"PREPARE"`)
		shown("")
		close(release)
		s.responses.Wait()
		shown("")
	})
}

// TestEpisodeLatch protects one trip per episode and rearming only on in-limit readings.
func TestEpisodeLatch(t *testing.T) {
	printers := []config.Printer{{Serial: "S1", Model: "P1S", Settings: map[string]any{pandabreath.AddressKey: "breath.local"}}, {Serial: "S2"}}
	state := printer.NewStore(printers)
	state.Apply("S1", []byte(`{"print":{"nozzle_temper":200,"bed_temper":60}}`))
	chamber := &chamberProbe{value: 81, known: true}
	var stops atomic.Int32
	cmd := stopFunc(func(string) error { stops.Add(1); return nil })
	s := New(printers, state, chamber, cmd, nil, notification.Settings{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s.send = func(context.Context, notification.Settings, string, string) error { return nil }
	for _, step := range []struct {
		name          string
		online, known bool
		value         float64
		stops         int
	}{
		{"trip", true, true, 81, 2},
		{"no retrip", true, true, 81, 2},
		{"device loss", true, false, 0, 2},
		{"printer offline", false, true, 20, 2},
		{"in limit", true, true, 20, 2},
		{"next episode", true, true, 81, 4},
	} {
		state.SetOnline("S1", step.online)
		chamber.known, chamber.value = step.known, step.value
		s.check(context.Background(), printers[0])
		s.responses.Wait()
		if got := int(stops.Load()); got != step.stops {
			t.Fatalf("%s: stops=%d, want %d", step.name, got, step.stops)
		}
	}
}
