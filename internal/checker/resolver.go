package checker

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"unicode"
)

// Resolver is the narrow DNS boundary used by destination validation and the
// pinned transport. net.Resolver satisfies it through LookupNetIP.
type Resolver interface {
	LookupNetIP(context.Context, string, string) ([]netip.Addr, error)
}

type failureCategory string

const (
	categoryTimeout    failureCategory = "timeout"
	categoryDNS        failureCategory = "dns"
	categoryConnection failureCategory = "connection"
	categoryTLS        failureCategory = "tls"
	categoryInternal   failureCategory = "internal"
)

type categorizedError struct {
	category failureCategory
	message  string
	cause    error
}

func (e *categorizedError) Error() string { return e.message }
func (e *categorizedError) Unwrap() error { return e.cause }

func destinationError(message string) error {
	return &categorizedError{category: categoryConnection, message: message}
}

func dnsError(message string, cause error) error {
	return &categorizedError{category: categoryDNS, message: message, cause: cause}
}

var metadataAddresses = map[netip.Addr]struct{}{
	netip.MustParseAddr("169.254.169.123"): {},
	netip.MustParseAddr("169.254.169.254"): {},
	netip.MustParseAddr("169.254.170.2"):   {},
	netip.MustParseAddr("100.100.100.200"): {},
	netip.MustParseAddr("192.0.0.192"):     {},
	netip.MustParseAddr("fd00:ec2::254"):   {},
}

// ValidateURL validates an absolute HTTP(S) destination and all of its current
// DNS answers. Errors deliberately contain only bounded policy categories,
// never the submitted URL, credentials, query, hostname, or resolver detail.
func ValidateURL(ctx context.Context, raw string, resolver Resolver) error {
	_, _, err := resolveURL(ctx, raw, resolver)
	return err
}

func resolveURL(ctx context.Context, raw string, resolver Resolver) (*url.URL, []netip.Addr, error) {
	parsed, host, err := parseDestination(raw)
	if err != nil {
		return nil, nil, err
	}

	if address, parseErr := netip.ParseAddr(host); parseErr == nil {
		address = address.Unmap()
		if err := validateAddress(address); err != nil {
			return nil, nil, err
		}
		return parsed, []netip.Addr{address}, nil
	}

	if resolver == nil {
		return nil, nil, dnsError("destination resolution unavailable", nil)
	}
	addresses, err := resolver.LookupNetIP(ctx, "ip", host)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, nil, dnsError("destination resolution canceled", ctxErr)
		}
		if isTimeoutError(err) {
			return nil, nil, safeError(categoryTimeout)
		}
		return nil, nil, dnsError("destination resolution failed", nil)
	}
	if len(addresses) == 0 {
		return nil, nil, dnsError("destination resolution returned no addresses", nil)
	}

	unique := make(map[netip.Addr]struct{}, len(addresses))
	for _, address := range addresses {
		if !address.IsValid() {
			return nil, nil, dnsError("destination resolution returned an invalid address", nil)
		}
		address = address.Unmap()
		if err := validateAddress(address); err != nil {
			return nil, nil, err
		}
		unique[address] = struct{}{}
	}

	validated := make([]netip.Addr, 0, len(unique))
	for address := range unique {
		validated = append(validated, address)
	}
	slices.SortFunc(validated, func(a, b netip.Addr) int { return a.Compare(b) })
	return parsed, validated, nil
}

func parseDestination(raw string) (*url.URL, string, error) {
	if raw == "" || strings.TrimSpace(raw) != raw || strings.ContainsFunc(raw, unicode.IsControl) {
		return nil, "", destinationError("invalid destination URL")
	}
	parsed, err := url.Parse(raw)
	if err != nil || !parsed.IsAbs() || parsed.Opaque != "" {
		return nil, "", destinationError("invalid destination URL")
	}
	if !strings.EqualFold(parsed.Scheme, "http") && !strings.EqualFold(parsed.Scheme, "https") {
		return nil, "", destinationError("unsupported destination scheme")
	}
	if parsed.User != nil {
		return nil, "", destinationError("destination credentials are forbidden")
	}
	host := parsed.Hostname()
	if host == "" {
		return nil, "", destinationError("destination host is required")
	}
	if strings.HasSuffix(parsed.Host, ":") {
		return nil, "", destinationError("invalid destination port")
	}
	if port := parsed.Port(); port != "" {
		value, err := strconv.ParseUint(port, 10, 16)
		if err != nil || value == 0 {
			return nil, "", destinationError("invalid destination port")
		}
	}
	return parsed, strings.ToLower(host), nil
}

func validateAddress(address netip.Addr) error {
	address = address.Unmap()
	if !address.IsValid() || address.IsLoopback() || address.IsLinkLocalUnicast() ||
		address.IsLinkLocalMulticast() || address.IsUnspecified() || address.IsMulticast() {
		return destinationError("blocked address")
	}
	if _, blocked := metadataAddresses[address]; blocked {
		return destinationError("blocked address")
	}
	return nil
}

func errorCategory(err error) failureCategory {
	var categorized *categorizedError
	if errors.As(err, &categorized) {
		return categorized.category
	}
	return categoryInternal
}

func safeError(category failureCategory) error {
	return &categorizedError{category: category, message: fmt.Sprintf("%s failure", category)}
}

func isTimeoutError(err error) bool {
	var timeout interface{ Timeout() bool }
	return errors.As(err, &timeout) && timeout.Timeout()
}
