package config

import (
	"errors"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
)

// DefaultPrinterPort is the MQTT TLS port of every Bambu printer.
const DefaultPrinterPort = "8883"

// WithDefaultPrinterPort returns addr with DefaultPrinterPort appended when
// addr has no port. An empty addr stays empty so Validate can report it.
func WithDefaultPrinterPort(addr string) string {
	if addr == "" {
		return ""
	}
	if _, _, err := net.SplitHostPort(addr); err == nil {
		return addr
	}
	if strings.HasPrefix(addr, "[") && strings.HasSuffix(addr, "]") {
		// Keep an escaped IPv6 zone intact until the transport parses the URL.
		if ip, err := netip.ParseAddr(addr[1 : len(addr)-1]); err == nil && ip.Is6() {
			addr = addr[1 : len(addr)-1]
		}
	}
	return net.JoinHostPort(addr, DefaultPrinterPort)
}

// DialHost returns the host for raw camera and FTPS connections. URL-based
// clients already decode the IPv6 zone separator when parsing the authority.
func (p Printer) DialHost() (string, error) {
	// Decode the authority exactly once, as the MQTT client does.
	u, err := url.Parse("tcp://" + p.Address)
	if err != nil {
		return "", errAddressForm
	}
	// The MQTT port is not used by either transport.
	host, _, err := net.SplitHostPort(u.Host)
	return host, err
}

// errAddressForm is the one rejection message of HostOnly. Address values
// never carry a scheme, path, or credentials, so one message covers every
// malformed form and this package's module settings reuse it.
var errAddressForm = errors.New("must be a host name or IP address with an optional port, without a scheme, path, or credentials")

// HostOnly validates a host name or IP address with an optional port and
// returns it in URL host form. A bare IPv6 address gets brackets.
func HostOnly(value string) (string, error) {
	if value == "" || strings.ContainsAny(value, "/?#@ \t") {
		return "", errAddressForm
	}
	if ip := net.ParseIP(value); ip != nil && strings.Contains(value, ":") {
		return "[" + value + "]", nil
	}
	// MQTT and web clients parse the authority as a URL before dialing.
	u, err := url.Parse("tcp://" + value)
	if err != nil {
		return "", errAddressForm
	}
	if strings.HasPrefix(value, "[") {
		// A bracketed host must be a valid IPv6 address, optionally with a zone.
		if ip, err := netip.ParseAddr(u.Hostname()); err != nil || !ip.Is6() {
			return "", errAddressForm
		}
		if strings.HasSuffix(value, "]") {
			return value, nil
		}
	}
	if host, port, err := net.SplitHostPort(value); err == nil {
		if host == "" {
			return "", errAddressForm
		}
		n, perr := strconv.Atoi(port)
		if perr != nil || n < 1 || n > 65535 {
			return "", errAddressForm
		}
		return value, nil
	}
	if strings.ContainsAny(value, ":[]") {
		return "", errAddressForm
	}
	return value, nil
}
