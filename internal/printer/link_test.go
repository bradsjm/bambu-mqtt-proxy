// A canceled connection callback must not take its replacement offline.
// The integration reconnect tests do not deliver a stale warmup after the
// replacement has subscribed, which previously disabled commands.
package printer

import (
	"context"
	"slices"
	"testing"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

type openClient struct{ mqtt.Client }

func (openClient) IsConnectionOpen() bool { return true }
func (openClient) Publish(string, byte, bool, any) mqtt.Token {
	return sentToken{}
}

type sentToken struct{ mqtt.Token }

func (sentToken) WaitTimeout(time.Duration) bool { return true }
func (sentToken) Error() error                   { return nil }

func TestStaleConnectionTransition(t *testing.T) {
	for _, tc := range []struct {
		name   string
		online bool
	}{{"delayed initial transition", false}, {"delayed warmup", true}} {
		t.Run(tc.name, func(t *testing.T) {
			var events []bool
			old, cancel := context.WithCancel(t.Context())
			l := &link{serial: "A", client: openClient{}, cancel: cancel, onOnline: func(_ string, online bool) {
				events = append(events, online)
			}}
			links := &Links{links: map[string]*link{"A": l}}
			l.reconnecting(nil, nil)
			l.setOnline(t.Context(), true)
			// Release the old callback only after the replacement is online.
			l.setOnline(old, tc.online)
			if !slices.Equal(events, []bool{true}) {
				t.Errorf("online events = %v, want [true]", events)
			}
			if err := links.Send("A", []byte(`{"command":"pause"}`)); err != nil {
				t.Errorf("send on replacement: %v", err)
			}
		})
	}
}
