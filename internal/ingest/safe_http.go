package ingest

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

const maxSafeRedirects = 5

var awsIPv6Metadata = netip.MustParseAddr("fd00:ec2::254")

// ValidateBaseURL enforces http(s), rejects credentials/queries/fragments, and normalizes the host.
func ValidateBaseURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("base_url is required")
	}
	u, err := url.Parse(trimmed)
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("invalid base_url %q", raw)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", fmt.Errorf("base_url must use http or https scheme: %q", raw)
	}
	if u.User != nil {
		return "", errors.New("base_url must not contain embedded user credentials")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("base_url must not contain query parameters or fragments")
	}
	u.Scheme = scheme
	u.Host = strings.ToLower(u.Host)
	u.Path = strings.TrimRight(u.Path, "/")
	return u.String(), nil
}

// NewSafeHTTPClient builds an HTTP client that blocks metadata/link-local SSRF and cross-origin redirects.
func NewSafeHTTPClient(timeout time.Duration, blockPrivate bool) *http.Client {
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	dialer := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	tr := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           safeDialContext(dialer, blockPrivate),
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          16,
		IdleConnTimeout:       60 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	return &http.Client{
		Timeout:   timeout,
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= maxSafeRedirects {
				return errors.New("too many redirects")
			}
			prev := via[len(via)-1].URL
			if !strings.EqualFold(req.URL.Host, prev.Host) {
				return errors.New("refusing cross-origin redirect")
			}
			if strings.EqualFold(prev.Scheme, "https") && !strings.EqualFold(req.URL.Scheme, "https") {
				return errors.New("refusing https-to-http redirect downgrade")
			}
			return nil
		},
	}
}

func safeDialContext(dialer *net.Dialer, blockPrivate bool) func(context.Context, string, string) (net.Conn, error) {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(address)
		if err != nil {
			return nil, fmt.Errorf("invalid dial address: %w", err)
		}
		ips, err := net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		if err != nil {
			return nil, err
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("no IP addresses resolved for %q", host)
		}
		var firstAllowed netip.Addr
		for _, ip := range ips {
			addr := ip.Unmap()
			if isBlockedDialIP(addr, blockPrivate) {
				return nil, fmt.Errorf("blocked connection to disallowed IP address %s", addr.String())
			}
			if !firstAllowed.IsValid() {
				firstAllowed = addr
			}
		}
		return dialer.DialContext(ctx, network, net.JoinHostPort(firstAllowed.String(), port))
	}
}

func isBlockedDialIP(addr netip.Addr, blockPrivate bool) bool {
	if !addr.IsValid() {
		return true
	}
	if addr.IsUnspecified() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() || addr.IsMulticast() || addr == awsIPv6Metadata {
		return true
	}
	if blockPrivate && (addr.IsLoopback() || addr.IsPrivate()) {
		return true
	}
	return false
}
