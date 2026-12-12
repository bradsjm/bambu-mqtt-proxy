// A toggle request must contain exactly one JSON object within the body limit.
// Accepting a valid prefix can mutate monitoring on malformed or oversized input.
// The session-token tests do not include bytes after the first object.
package detection

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMonitoringPutBodyBoundary(t *testing.T) {
	const object = `{"enabled":false}`
	for _, tc := range []struct {
		name, suffix string
		code         int
	}{
		{"second value", "\n{}", 400},
		{"malformed", "!", 400},
		{"over limit", strings.Repeat(" ", 4097-len(object)), 400},
		{"at limit", strings.Repeat("\t", 4096-len(object)), 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newEtWorld(t)
			req := httptest.NewRequest(http.MethodPut, "/detection/S1", strings.NewReader(object+tc.suffix))
			req.SetPathValue("serial", "S1")
			rr := httptest.NewRecorder()
			w.engine.handlePut(rr, req)
			if rr.Code != tc.code || w.status().Enabled != (tc.code == 400) {
				t.Fatalf("status=%d enabled=%t", rr.Code, w.status().Enabled)
			}
		})
	}
}
