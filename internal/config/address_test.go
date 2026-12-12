// Printer addresses and serials must identify usable MQTT destinations.
// Defaulting alone can hide malformed ports or allow a wildcard subscription.
// Plain IPv6 tests miss the zone on a link-local URL.
package config

import "testing"

// TestWithDefaultPrinterPort covers the default-port append: a bare host or
// bracketed IPv6 address gains :8883, a value with a port and an empty
// value stay unchanged.
func TestWithDefaultPrinterPort(t *testing.T) {
	cases := []struct {
		in, want string
	}{
		{"", ""},
		{"h", "h:8883"},
		{"h:1883", "h:1883"},
		{"10.0.0.1", "10.0.0.1:8883"},
		{"fe80::1", "[fe80::1]:8883"},
		{"[fe80::1]", "[fe80::1]:8883"},
		{"[fe80::1%25eth0]", "[fe80::1%25eth0]:8883"},
		{"[fe80::1]:1", "[fe80::1]:1"},
	}
	for _, tc := range cases {
		if got := WithDefaultPrinterPort(tc.in); got != tc.want {
			t.Errorf("WithDefaultPrinterPort(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

// TestHostOnly covers the host-or-IP address validation: host names and
// host:port pairs pass unchanged, a bare IPv6 address is bracketed, and
// every scheme, path, credential, or malformed port form is rejected.
func TestHostOnly(t *testing.T) {
	accepted := []struct {
		in, want string
	}{
		{"panda.local", "panda.local"},
		{"10.0.0.2:81", "10.0.0.2:81"},
		{"fe80::1", "[fe80::1]"},
		{"[fe80::1]:80", "[fe80::1]:80"},
		{"[fe80::1%25eth0]:80", "[fe80::1%25eth0]:80"},
	}
	for _, tc := range accepted {
		got, err := HostOnly(tc.in)
		if err != nil {
			t.Errorf("HostOnly(%q) rejected: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("HostOnly(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
	rejected := []string{"", "ws://h/ws", "http://h", "h/ws", "u@h", "h:0", "h:x", "a:b:c", "h ws"}
	for _, in := range rejected {
		if _, err := HostOnly(in); err == nil {
			t.Errorf("HostOnly(%q) accepted, want rejection", in)
		}
	}
}

func TestRejectUnusablePrinterRoutes(t *testing.T) {
	for _, address := range []string{"h:x", "h:0", "h:+80", "h:65536", "tcp://host", "h:1:2", "user@host", "host\n", "[::1"} {
		cfg := Config{Printers: []Printer{{Serial: "P", Address: address, Password: "p"}}}
		cfg.ApplyDefaults()
		if err := cfg.Validate(); err == nil {
			t.Errorf("accepted invalid address %q", address)
		}
	}
	for _, serial := range []string{"#", "A/B", "+", "a\x00b"} {
		cfg := Config{Printers: []Printer{{Serial: serial, Address: "h", Password: "p"}}}
		cfg.ApplyDefaults()
		if err := cfg.Validate(); err == nil {
			t.Errorf("accepted invalid serial %q", serial)
		}
	}
}

func TestListenerConflictsAfterOverrides(t *testing.T) {
	for _, tc := range []struct {
		ports []Listener
		http  string
		valid bool
	}{
		{[]Listener{{Port: 8883}, {Port: 8883, TLS: true}}, "8080", false},
		{[]Listener{{Port: 6000}}, "8080", false},
		{[]Listener{{Port: 1883}}, "6000", false},
		{[]Listener{{Port: 1883}}, "1883", false},
		{[]Listener{{Port: 8080}}, "9090", true},
	} {
		t.Setenv(EnvHTTPPort, tc.http)
		cfg := Config{Listen: tc.ports, Printers: []Printer{{Serial: "S", Address: "[::1]", Password: "p"}}}
		if err := cfg.ApplyEnv(); err != nil {
			t.Fatal(err)
		}
		cfg.ApplyDefaults()
		err := cfg.Validate()
		if err == nil {
			err = cfg.ValidateEffective()
		}
		if (err == nil) != tc.valid {
			t.Errorf("listeners %v, HTTP %s: valid=%t, want %t: %v", tc.ports, tc.http, err == nil, tc.valid, err)
		}
	}
}

// TestApplyDefaultsPrinterPort requires ApplyDefaults to give every printer
// address the default port, after which Validate accepts the config.
func TestApplyDefaultsPrinterPort(t *testing.T) {
	cfg := &Config{
		Printers: []Printer{{Serial: "S1", Address: "h", Password: "1111"}},
	}
	cfg.ApplyDefaults()
	if cfg.Printers[0].Address != "h:8883" {
		t.Fatalf("address after ApplyDefaults = %q, want h:8883", cfg.Printers[0].Address)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}
