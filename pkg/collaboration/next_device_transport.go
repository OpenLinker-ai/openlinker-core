package collaboration

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"time"
)

type deviceCourier struct {
	roots  *x509.CertPool
	lookup func(context.Context, string, string) ([]netip.Addr, error)
	dial   func(context.Context, string, string) (net.Conn, error)
}

type deviceConnection struct {
	conn        *tls.Conn
	grant       *pushAccess
	destination *url.URL
	sub         deviceCredentials
}

var deviceSpecialAddresses = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"), netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"), netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.31.196.0/24"), netip.MustParsePrefix("192.52.193.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"), netip.MustParsePrefix("192.175.48.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"), netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"), netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("2001::/23"), netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"), netip.MustParsePrefix("3fff::/20"),
}

func devicePublicAddress(addr netip.Addr) bool {
	if !addr.IsGlobalUnicast() || addr.IsPrivate() || addr.Is4In6() || addr.Zone() != "" {
		return false
	}
	if addr.Is6() && addr.As16()[0]>>5 != 1 {
		return false
	}
	for _, p := range deviceSpecialAddresses {
		if p.Contains(addr) {
			return false
		}
	}
	return true
}

func deviceResolve(ctx context.Context, _ string, host string) ([]netip.Addr, error) {
	values, err := net.DefaultResolver.LookupHost(ctx, host+".")
	if err != nil {
		return nil, err
	}
	ips := make([]netip.Addr, 0, len(values))
	for _, value := range values {
		addr, err := netip.ParseAddr(value)
		if err != nil {
			return nil, errDeviceAccess
		}
		ips = append(ips, addr)
	}
	return ips, nil
}

func (courier deviceCourier) open(ctx context.Context, grant *pushAccess, sub deviceCredentials) (*deviceConnection, string) {
	if !grant.valid(sub) {
		return nil, "failed"
	}
	u, err := url.Parse(sub.Endpoint)
	if err != nil {
		return nil, "failed"
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	lookup := courier.lookup
	if lookup == nil {
		lookup = deviceResolve
	}
	addresses, err := lookup(ctx, "ip", u.Hostname())
	if err != nil || len(addresses) == 0 {
		var dns *net.DNSError
		if errors.Is(err, errDeviceAccess) || errors.As(err, &dns) && dns.IsNotFound {
			return nil, "failed"
		}
		return nil, "retry"
	}
	if len(addresses) > 32 {
		return nil, "failed"
	}
	for _, addr := range addresses {
		if !devicePublicAddress(addr) {
			return nil, "failed"
		}
	}
	port := uint64(443)
	if u.Port() != "" {
		port, err = strconv.ParseUint(u.Port(), 10, 16)
		if err != nil || port == 0 {
			return nil, "failed"
		}
	}
	dial := courier.dial
	if dial == nil {
		dial = (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: -1}).DialContext
	}
	for _, addr := range addresses {
		pin := netip.AddrPortFrom(addr, uint16(port))
		conn, err := dial(ctx, "tcp", pin.String())
		if err != nil {
			continue
		}
		peer, ok := conn.RemoteAddr().(*net.TCPAddr)
		if !ok || peer == nil || peer.AddrPort().Addr().Unmap() != addr || peer.AddrPort().Port() != uint16(port) {
			_ = conn.Close()
			return nil, "failed"
		}
		tlsConn := tls.Client(conn, &tls.Config{ServerName: u.Hostname(), RootCAs: courier.roots, MinVersion: tls.VersionTLS12, NextProtos: []string{"http/1.1"}})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			var cert *tls.CertificateVerificationError
			if errors.As(err, &cert) {
				return nil, "failed"
			}
			return nil, "retry"
		}
		return &deviceConnection{conn: tlsConn, grant: grant, destination: u, sub: sub}, ""
	}
	return nil, "retry"
}

func (d *deviceConnection) close() {
	if d != nil && d.conn != nil {
		_ = d.conn.Close()
	}
}

func (d *deviceConnection) send(ctx context.Context, locator string, now, end time.Time) string {
	ttl := min(int64(end.Sub(now)/time.Second), int64(300))
	if ttl < 1 || ctx.Err() != nil {
		return "suppressed"
	}
	body, err := devicePayload(d.sub, locator)
	if err != nil {
		return "suppressed"
	}
	auth, err := d.grant.vapid("https://"+d.destination.Host, now)
	if err != nil {
		return "failed"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, d.sub.Endpoint, bytes.NewReader(body))
	if err != nil {
		return "failed"
	}
	req.Close = true
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Content-Encoding", "aes128gcm")
	req.Header.Set("Authorization", auth)
	req.Header.Set("TTL", strconv.FormatInt(ttl, 10))
	deadline := time.Now().Add(min(5*time.Second, end.Sub(now)))
	if limit, ok := ctx.Deadline(); ok && limit.Before(deadline) {
		deadline = limit
	}
	if err = d.conn.SetDeadline(deadline); err != nil || ctx.Err() != nil {
		return "suppressed"
	}
	stop := context.AfterFunc(ctx, func() { _ = d.conn.SetDeadline(time.Now()) })
	defer stop()
	if err = req.Write(d.conn); err != nil {
		return "unknown"
	}
	response, err := http.ReadResponse(bufio.NewReader(io.LimitReader(d.conn, 16384)), req)
	if err != nil {
		return "unknown"
	}
	switch response.StatusCode {
	case http.StatusCreated:
		return "accepted"
	case http.StatusGone, http.StatusNotFound:
		return "invalid"
	default:
		return "unknown"
	}
}
