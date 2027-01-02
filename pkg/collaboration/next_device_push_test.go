package collaboration

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/hkdf"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

const syntheticPushOrigin = "https://example.com"
const syntheticPushBase = syntheticPushOrigin + "/send/"
const syntheticPushIP = "93.184.216.34"

type syntheticPushPeer struct {
	net.Conn
	peer *net.TCPAddr
}

func (p syntheticPushPeer) RemoteAddr() net.Addr { return p.peer }

type syntheticPushRequest struct {
	method, host, path string
	headers            http.Header
	data               []byte
}

type syntheticPushServer struct {
	requests chan syntheticPushRequest
	server   *httptest.Server
	status   atomic.Int32
	calls    atomic.Int64
	redirect atomic.Int64
	root     *x509.CertPool
}

func newSyntheticPushServer(t *testing.T) *syntheticPushServer {
	t.Helper()
	s := &syntheticPushServer{requests: make(chan syntheticPushRequest, 256)}
	s.status.Store(http.StatusCreated)
	s.server = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirected" {
			s.redirect.Add(1)
			w.WriteHeader(200)
			return
		}
		data, err := io.ReadAll(io.LimitReader(r.Body, 8192))
		if err != nil {
			w.WriteHeader(400)
			return
		}
		s.calls.Add(1)
		s.requests <- syntheticPushRequest{r.Method, r.Host, r.URL.RequestURI(), r.Header.Clone(), data}
		status := s.status.Load()
		if status == 0 {
			if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
				_ = conn.Close()
			}
			return
		}
		if status >= 300 && status < 400 {
			w.Header().Set("Location", syntheticPushOrigin+"/redirected")
		}
		if status == 201 {
			w.Header().Set("Location", syntheticPushOrigin+"/accepted/opaque")
		}
		w.WriteHeader(int(status))
	}))
	t.Cleanup(s.server.Close)
	s.root = x509.NewCertPool()
	s.root.AddCert(s.server.Certificate())
	return s
}

func (s *syntheticPushServer) courier() deviceCourier {
	return deviceCourier{
		roots: s.root,
		lookup: func(_ context.Context, network, host string) ([]netip.Addr, error) {
			if network != "ip" || host != "example.com" {
				return nil, errors.New("unexpected lookup")
			}
			return []netip.Addr{netip.MustParseAddr(syntheticPushIP)}, nil
		},
		dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if network != "tcp" || addr != syntheticPushIP+":443" {
				return nil, errors.New("unverified transport address")
			}
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", s.server.Listener.Addr().String())
			if err != nil {
				return nil, err
			}
			return syntheticPushPeer{conn, &net.TCPAddr{IP: net.ParseIP(syntheticPushIP), Port: 443}}, nil
		},
	}
}

func syntheticPushKey(t *testing.T) *ecdh.PrivateKey {
	t.Helper()
	k, err := ecdh.P256().GenerateKey(rand.Reader)
	require.NoError(t, err)
	return k
}

func syntheticPushRaw(t *testing.T, n int) string {
	t.Helper()
	data := make([]byte, n)
	_, err := rand.Read(data)
	require.NoError(t, err)
	return base64.RawURLEncoding.EncodeToString(data)
}

func syntheticPushConfig(t *testing.T) *config.Config {
	t.Helper()
	return &config.Config{WorkPushGeneration: 8, WorkPushServices: syntheticPushBase, WorkPushSubject: "mailto:synthetic@example.invalid", WorkPushVAPIDPrivateKey: base64.RawURLEncoding.EncodeToString(syntheticPushKey(t).Bytes())}
}

func syntheticPushDerive(t *testing.T, key, salt, info []byte, n int) []byte {
	t.Helper()
	result := make([]byte, n)
	_, err := io.ReadFull(hkdf.New(sha256.New, key, salt, info), result)
	require.NoError(t, err)
	return result
}

func syntheticPushVerify(t *testing.T, r syntheticPushRequest, cfg *config.Config, sub deviceCredentials, user *ecdh.PrivateKey) string {
	t.Helper()
	return syntheticPushVerifyOrigin(t, r, cfg, sub, user, syntheticPushOrigin)
}

func syntheticPushVerifyOrigin(t *testing.T, r syntheticPushRequest, cfg *config.Config, sub deviceCredentials, user *ecdh.PrivateKey, origin string) string {
	t.Helper()
	require.Equal(t, "POST", r.method)
	require.True(t, "https://"+r.host == origin)
	require.True(t, origin+r.path == sub.Endpoint)
	require.Equal(t, "application/octet-stream", r.headers.Get("Content-Type"))
	require.Equal(t, "aes128gcm", r.headers.Get("Content-Encoding"))
	require.Empty(t, r.headers.Get("Cookie"))
	require.Empty(t, r.headers.Get("Referer"))
	ttl, err := strconv.ParseInt(r.headers.Get("TTL"), 10, 64)
	require.NoError(t, err)
	require.Positive(t, ttl)
	require.LessOrEqual(t, ttl, int64(300))
	auth := r.headers.Get("Authorization")
	require.True(t, strings.HasPrefix(auth, "vapid t="))
	token, public, found := strings.Cut(strings.TrimPrefix(auth, "vapid t="), ", k=")
	require.True(t, found)
	raw := base64.RawURLEncoding.Strict()
	sk, err := raw.DecodeString(cfg.WorkPushVAPIDPrivateKey)
	require.NoError(t, err)
	signing, err := ecdsa.ParseRawPrivateKey(elliptic.P256(), sk)
	require.NoError(t, err)
	key, err := signing.PublicKey.Bytes()
	require.NoError(t, err)
	require.True(t, public == raw.EncodeToString(key))
	var claims jwt.RegisteredClaims
	parsed, err := jwt.ParseWithClaims(token, &claims, func(tok *jwt.Token) (any, error) { return &signing.PublicKey, nil }, jwt.WithValidMethods([]string{"ES256"}), jwt.WithExpirationRequired(), jwt.WithAudience(origin), jwt.WithSubject(cfg.WorkPushSubject))
	require.NoError(t, err)
	require.True(t, parsed.Valid)
	require.LessOrEqual(t, time.Until(claims.ExpiresAt.Time), 12*time.Hour)
	require.Greater(t, len(r.data), 102)
	require.Less(t, len(r.data), 4096)
	require.EqualValues(t, 4096, binary.BigEndian.Uint32(r.data[16:20]))
	require.EqualValues(t, 65, r.data[20])
	peer, err := ecdh.P256().NewPublicKey(r.data[21:86])
	require.NoError(t, err)
	require.False(t, bytes.Equal(peer.Bytes(), key))
	shared, err := user.ECDH(peer)
	require.NoError(t, err)
	secret, err := raw.DecodeString(sub.Auth)
	require.NoError(t, err)
	info := bytes.Join([][]byte{[]byte("WebPush: info\x00"), user.PublicKey().Bytes(), peer.Bytes()}, nil)
	ikm := syntheticPushDerive(t, shared, secret, info, 32)
	cek := syntheticPushDerive(t, ikm, r.data[:16], []byte("Content-Encoding: aes128gcm\x00"), 16)
	nonce := syntheticPushDerive(t, ikm, r.data[:16], []byte("Content-Encoding: nonce\x00"), 12)
	block, err := aes.NewCipher(cek)
	require.NoError(t, err)
	aead, err := cipher.NewGCM(block)
	require.NoError(t, err)
	plain, err := aead.Open(nil, nonce, r.data[86:], nil)
	require.NoError(t, err)
	require.NotEmpty(t, plain)
	require.EqualValues(t, 2, plain[len(plain)-1])
	var payload map[string]string
	require.NoError(t, json.Unmarshal(plain[:len(plain)-1], &payload))
	require.Len(t, payload, 2)
	require.Equal(t, "workbench", payload["type"])
	locator, err := raw.DecodeString(payload["locator"])
	require.NoError(t, err)
	require.Len(t, locator, 32)
	return payload["locator"]
}

func TestNextDeviceIndependentPushTLS(t *testing.T) {
	s := newSyntheticPushServer(t)
	cfg := syntheticPushConfig(t)
	grant, err := newPushAccess(cfg)
	require.NoError(t, err)
	user := syntheticPushKey(t)
	sub := deviceCredentials{Endpoint: syntheticPushBase + syntheticPushRaw(t, 48), P256DH: base64.RawURLEncoding.EncodeToString(user.PublicKey().Bytes()), Auth: syntheticPushRaw(t, 16)}
	var previous []byte
	for _, tt := range []struct {
		status int32
		want   string
	}{
		{201, "accepted"}, {200, "unknown"}, {202, "unknown"}, {204, "unknown"}, {307, "unknown"}, {410, "invalid"}, {404, "invalid"}, {429, "unknown"}, {500, "unknown"}, {0, "unknown"},
	} {
		s.status.Store(tt.status)
		courier := s.courier()
		link, state := courier.open(t.Context(), grant, sub)
		require.Equal(t, "", state)
		require.NotNil(t, link)
		now := time.Now().UTC()
		locator := syntheticPushRaw(t, 32)
		result := link.send(t.Context(), locator, now, now.Add(2*time.Minute))
		link.close()
		require.Equal(t, tt.want, result, "HTTP %d", tt.status)
		select {
		case r := <-s.requests:
			require.True(t, locator == syntheticPushVerify(t, r, cfg, sub, user))
			require.False(t, bytes.Equal(previous, r.data[:86]))
			previous = r.data[:86]
		case <-time.After(2 * time.Second):
			t.Fatal("the local TLS peer received no request")
		}
	}
	require.Zero(t, s.redirect.Load())
	require.EqualValues(t, 10, s.calls.Load())
	for _, p := range []struct {
		locator string
		ttl     time.Duration
	}{
		{syntheticPushRaw(t, 32), 0}, {syntheticPushRaw(t, 32), time.Millisecond}, {"unsafe/", time.Minute}, {syntheticPushRaw(t, 16), time.Minute},
	} {
		link, state := s.courier().open(t.Context(), grant, sub)
		require.Empty(t, state)
		require.NotNil(t, link)
		start := time.Now().UTC()
		require.Equal(t, "suppressed", link.send(t.Context(), p.locator, start, start.Add(p.ttl)))
		link.close()
	}
	require.EqualValues(t, 10, s.calls.Load())
}

func TestNextDevicePushAddressAndConfiguration(t *testing.T) {
	for _, raw := range []string{"0.0.0.0", "127.0.0.1", "10.11.12.13", "100.65.0.3", "169.254.169.254", "172.16.1.2", "192.168.1.2", "192.0.0.9", "192.0.2.1", "198.19.0.2", "198.51.100.1", "203.0.113.2", "224.0.0.1", "255.255.255.255", "::", "::1", "::ffff:10.1.1.1", "::ffff:93.184.216.34", "64:ff9b::c000:201", "100::1", "fc00::1", "fe80::1%lo0", "ff01::1", "2001:db8::1", "2002:7f00:1::", "2001::1", "3fff::1"} {
		require.False(t, devicePublicAddress(netip.MustParseAddr(raw)), raw)
	}
	for _, raw := range []string{syntheticPushIP, "2606:4700:4700::1111"} {
		require.True(t, devicePublicAddress(netip.MustParseAddr(raw)), raw)
	}
	for _, mutate := range []func(*config.Config){
		func(c *config.Config) { c.WorkPushGeneration = 0 },
		func(c *config.Config) {
			c.WorkPushVAPIDPrivateKey = base64.RawURLEncoding.EncodeToString(make([]byte, 32))
		},
		func(c *config.Config) { c.WorkPushVAPIDPrivateKey += "=" },
		func(c *config.Config) { c.WorkPushSubject = "https://elsewhere.invalid/" },
		func(c *config.Config) { c.WorkPushSubject = "mailto:not a mailbox" },
		func(c *config.Config) { c.WorkPushSubject += "\n" },
		func(c *config.Config) { c.WorkPushServices = "https://127.0.0.1:443/" },
		func(c *config.Config) { c.WorkPushServices = "http://example.com/send/" },
		func(c *config.Config) { c.WorkPushServices = "https://example.com@evil.invalid/send/" },
		func(c *config.Config) { c.WorkPushServices = "https://example.com/send" },
		func(c *config.Config) { c.WorkPushServices = "https://example.com/send//" },
		func(c *config.Config) { c.WorkPushServices = "https://example.com/send/../private/" },
		func(c *config.Config) { c.WorkPushServices = "https://example.com/send/%2e%2e/" },
		func(c *config.Config) {
			c.WorkPushServices = syntheticPushBase + ",https://host.invalid/send/?token=hidden"
		},
	} {
		cfg := syntheticPushConfig(t)
		mutate(cfg)
		_, err := newPushAccess(cfg)
		require.Error(t, err)
		require.NotContains(t, err.Error(), "hidden")
	}
	cfg := syntheticPushConfig(t)
	grant, err := newPushAccess(cfg)
	require.NoError(t, err)
	user := syntheticPushKey(t)
	sub := deviceCredentials{Endpoint: syntheticPushBase + "opaque_-12:abc", Auth: syntheticPushRaw(t, 16), P256DH: base64.RawURLEncoding.EncodeToString(user.PublicKey().Bytes())}
	require.True(t, grant.valid(sub))
	for _, url := range []string{syntheticPushBase, syntheticPushBase + "..", syntheticPushBase + "x/y", syntheticPushBase + "%2fopaque", syntheticPushBase + "private?query=1", syntheticPushBase + "opaque#private", "https://example.com.evil.invalid/send/key", "https://example.com:8181/send/key", "https://user@example.com/send/key", "https://EXAMPLE.com/send/key", syntheticPushBase + strings.Repeat("a", 4097)} {
		bad := sub
		bad.Endpoint = url
		require.False(t, grant.valid(bad))
	}
	s := newSyntheticPushServer(t)
	for _, ips := range [][]netip.Addr{nil, {netip.MustParseAddr("127.0.0.1")}, {netip.MustParseAddr(syntheticPushIP), netip.MustParseAddr("::1")}} {
		cour := s.courier()
		cour.lookup = func(context.Context, string, string) ([]netip.Addr, error) { return ips, nil }
		cour.dial = func(context.Context, string, string) (net.Conn, error) {
			t.Error("private or mixed addresses must never be dialed")
			return nil, net.ErrClosed
		}
		link, state := cour.open(t.Context(), grant, sub)
		require.Nil(t, link)
		require.NotEmpty(t, state)
	}
	cour := s.courier()
	cour.dial = func(ctx context.Context, network, addr string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", s.server.Listener.Addr().String())
	}
	link, state := cour.open(t.Context(), grant, sub)
	require.Nil(t, link)
	require.Equal(t, "failed", state)
	require.Zero(t, s.calls.Load())
}
