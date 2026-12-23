// Package module defines optional capabilities and their core-owned lifecycle.
package module

import (
	"context"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// Module declares one optional capability's hooks.
type Module struct {
	// Name is the stable key used by the wall, status, and MCP.
	Name string
	// Run performs background work until cancellation and returns after cleanup.
	Run func(ctx context.Context) error
	// State returns non-blocking per-printer state.
	State func(serial string) any
	// Display returns non-blocking camera wall readings, alerts, and panels.
	Display func(serial string) *Display
	// StatusValue returns the module's status member.
	StatusValue func() any
	// Routes contains handlers mounted on the shared listener.
	Routes []Route
	// MCP registers tools with unique names on the shared server.
	MCP func(s *mcp.Server)
}

// Display is one module's contribution to one printer tile. The wall polls
// /camera/status, so values may change on every poll.
type Display struct {
	// Readings holds short values that join the tile's temperature row.
	Readings []Reading `json:"readings,omitempty"`
	// Alerts holds conditions that need the user, shown on every tile.
	Alerts []Alert `json:"alerts,omitempty"`
	// Panel is an optional titled section in the tile details.
	Panel *Panel `json:"panel,omitempty"`
}

// Reading is one short value in the tile's reading row.
type Reading struct {
	// Icon names a wall icon, such as "power" or "thermo". Without a known
	// icon the reading shows only its text.
	Icon string `json:"icon,omitempty"`
	// Text is the display-ready value, including its unit.
	Text string `json:"text"`
	// Tone colors the text: "calm", "info", "warn", "error", or empty for
	// neutral.
	Tone string `json:"tone,omitempty"`
	// Title names the value for the tooltip and screen readers.
	Title string `json:"title,omitempty"`
}

// Alert is one condition in the tile's alert list. Return it only while the
// condition matters: an "error" alert, or a "warning" alert during a print,
// puts the printer under "needs attention".
type Alert struct {
	// Severity is "info", "warning", or "error".
	Severity string `json:"severity"`
	// Text states what happened and what to do.
	Text string `json:"text"`
}

// Panel is one titled section of label and value rows in the tile details.
type Panel struct {
	// Title names the section.
	Title string `json:"title"`
	// Rows are shown in order.
	Rows []Row `json:"rows"`
}

// Row is one label and value pair in a panel.
type Row struct {
	// Label names the value.
	Label string `json:"label"`
	// Value is the display-ready value, including its unit.
	Value string `json:"value"`
	// Tone colors the value with the Reading tone vocabulary.
	Tone string `json:"tone,omitempty"`
	// Section is a subheading rendered when it differs from the previous row's.
	Section string `json:"section,omitempty"`
	// Note is a muted line under the value.
	Note string `json:"note,omitempty"`
}
