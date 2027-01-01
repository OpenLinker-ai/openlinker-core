package collaboration

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/stretchr/testify/require"
)

const syntheticWNSTrust = "wns-webpush-v1"
const syntheticWNSHost = "synthetic-1.notify.windows.com"
const syntheticWNSOrigin = "https://" + syntheticWNSHost
const syntheticWNSPath = syntheticWNSOrigin + "/w/?token="

func TestNextDeviceWindowsPushValidation(t *testing.T) {
	cfg := syntheticPushConfig(t)
	grant, err := newPushAccess(cfg)
	require.NoError(t, err)
	user := syntheticPushKey(t)
	key := syntheticPushRaw(t, 48)
	x := deviceCredentials{Endpoint: syntheticWNSPath + key, P256DH: base64.RawURLEncoding.EncodeToString(user.PublicKey().Bytes()), Auth: syntheticPushRaw(t, 16)}
	require.False(t, grant.valid(x))
	for n, s := range []string{syntheticWNSTrust + "," + syntheticWNSTrust, syntheticWNSTrust + ",", "WNS-WEBPUSH-V1", "wns-webpush", "https://*.notify.windows.com/w/", syntheticWNSOrigin + "/w/", syntheticWNSPath + key, strings.Repeat(syntheticPushBase+",", 16) + syntheticWNSTrust} {
		cfg.WorkPushServices = s
		_, err := newPushAccess(cfg)
		if err == nil {
			t.Errorf("rejected configuration %d accepted", n)
		}
	}
	cfg.WorkPushServices = syntheticPushBase + ", " + syntheticWNSTrust
	grant, err = newPushAccess(cfg)
	require.NoError(t, err)
	require.True(t, grant.valid(x))
	valid := func(raw string) bool { sub := x; sub.Endpoint = raw; return grant.valid(sub) }
	for i, raw := range []string{syntheticWNSPath + key + "%2f%2B%3D%3d", syntheticWNSPath + key + "%2b%2F", syntheticWNSPath + key + "_-", syntheticWNSPath + key + "=", syntheticPushBase + key + ":tag~"} {
		if !valid(raw) {
			t.Errorf("well-formed endpoint %d refused", i)
		}
	}
	suffix := "/w/?token=" + key
	for i, host := range []string{"notify.windows.com", "x.y.notify.windows.com", "localhost", "127.0.0.1", "a.notify.windows.com.invalid", "xnotify.windows.com", "user@" + syntheticWNSHost, syntheticWNSHost + ":443", syntheticWNSHost + ":8443", syntheticWNSHost + ".", syntheticWNSHost + "@evil.invalid", "%61.notify.windows.com", "xn--aa.notify.windows.com", "-a.notify.windows.com", "a-.notify.windows.com", "a_b.notify.windows.com", "歧义.notify.windows.com", strings.ToUpper(syntheticWNSHost), strings.Repeat("x", 64) + ".notify.windows.com"} {
		if valid("https://" + host + suffix) {
			t.Errorf("bad destination %d admitted", i)
		}
	}
	for i, raw := range []string{"http://" + syntheticWNSHost + suffix, "HTTPS://" + syntheticWNSHost + suffix, syntheticPushBase + key + "?token=" + key, syntheticWNSTrust + key, syntheticWNSOrigin + "/?token=" + key, syntheticWNSOrigin + "/w?token=" + key, syntheticWNSOrigin + "/w//?token=" + key, syntheticWNSOrigin + "/%77/?token=" + key, syntheticWNSOrigin + "/w/../?token=" + key, syntheticWNSOrigin + "/w/?Token=" + key, syntheticWNSOrigin + "/w/?key=" + key, syntheticWNSPath, syntheticWNSPath + "x", syntheticWNSPath + strings.Repeat("x", 3072), syntheticWNSPath + key + "#"} {
		if valid(raw) {
			t.Errorf("bad resource %d admitted", i)
		}
	}
	for i, part := range []string{"+", "/", "?token=x", "#x", ";foo=1", "&", "&token=other", "&extra=v", "\x00", "\n", " ", "=" + "more", "===", "%", "%20", "%252F", "%26", "%0a", "%3f", "%3Dmore", "%zz", "\\", ".", "~"} {
		if valid(syntheticWNSPath + key + part) {
			t.Errorf("bad query %d admitted", i)
		}
	}
}

func TestNextDeviceWindowsPushScope(t *testing.T) {
	cfg := syntheticPushConfig(t)
	cfg.WorkBindingSecret = syntheticPushRaw(t, 32)
	original, err := newPushAccess(cfg)
	require.NoError(t, err)
	cfg.WorkPushServices = syntheticWNSTrust
	g, err := newPushAccess(cfg)
	require.NoError(t, err)
	c := &command{cfg: cfg, deployment: "synthetic", now: time.Now().UTC(), nextState: &nextPolicy{}}
	p := &auth.AuthPrincipal{LoginEnd: c.now.Add(time.Hour)}
	require.NotEqual(t, deviceConsentTag(c, p, g, "stamp", "ref"), deviceConsentTag(c, p, original, "stamp", "ref"))
	user := syntheticPushKey(t)
	key := syntheticPushRaw(t, 48)
	c.input = M{"subscription": M{"endpoint": syntheticWNSPath + key, "expirationTime": nil, "keys": M{"p256dh": base64.RawURLEncoding.EncodeToString(user.PublicKey().Bytes()), "auth": syntheticPushRaw(t, 16)}, "permission": "granted", "quiet": nil}}
	_, err = parseDeviceRegistration(c, original, p.LoginEnd)
	require.Error(t, err)
	reg, err := parseDeviceRegistration(c, g, p.LoginEnd)
	require.NoError(t, err)
	require.True(t, reg.credentials.Endpoint == syntheticWNSPath+key)
	b := deviceBinding{device: "dev", login: "login", endpoint: deviceEndpointDigest(c, reg.credentials.Endpoint), key: deviceKeyDigest(c, g), expiry: reg.until}
	aead, aad, err := b.encryption(c)
	require.NoError(t, err)
	raw, err := json.Marshal(reg.credentials)
	require.NoError(t, err)
	blob := aead.Seal(nil, nil, raw, aad)
	require.False(t, bytes.Contains(blob, []byte(key)) || bytes.Contains(aad, []byte(key)))
	sub, ok := b.open(c, g, blob)
	require.True(t, ok && sub == reg.credentials)
	_, ok = b.open(c, original, blob)
	require.False(t, ok)
	b.endpoint = deviceEndpointDigest(c, syntheticWNSPath+syntheticPushRaw(t, 48))
	_, ok = b.open(c, g, blob)
	require.False(t, ok)
}

func TestNextDeviceWindowsPushTLS(t *testing.T) {
	cfg := syntheticPushConfig(t)
	cfg.WorkPushServices = syntheticWNSTrust
	g, err := newPushAccess(cfg)
	require.NoError(t, err)
	user := syntheticPushKey(t)
	x := deviceCredentials{Endpoint: syntheticWNSPath + syntheticPushRaw(t, 48) + "%2b%2F%3d%3D", P256DH: base64.RawURLEncoding.EncodeToString(user.PublicKey().Bytes()), Auth: syntheticPushRaw(t, 16)}
	now := time.Now().UTC()
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{syntheticWNSHost}, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	require.NoError(t, err)
	requests := make(chan syntheticPushRequest, 5)
	status := make(chan int, 5)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || r.TLS.ServerName != syntheticWNSHost || r.Host != syntheticWNSHost || "https://"+r.Host+r.RequestURI != x.Endpoint {
			t.Error("wrong SNI, Host or raw resource")
			w.WriteHeader(400)
			return
		}
		raw, err := io.ReadAll(io.LimitReader(r.Body, 8192))
		if err != nil {
			t.Error("could not read local request")
			w.WriteHeader(400)
			return
		}
		requests <- syntheticPushRequest{r.Method, r.Host, r.RequestURI, r.Header.Clone(), raw}
		code := <-status
		if code == 307 {
			w.Header().Set("Location", "https://redirect.invalid/")
		}
		w.WriteHeader(code)
	}))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	t.Cleanup(server.Close)
	root := x509.NewCertPool()
	root.AddCert(server.Certificate())
	public := netip.MustParseAddr(syntheticPushIP)
	var lookups, dials int
	cour := deviceCourier{roots: root, lookup: func(_ context.Context, network, host string) ([]netip.Addr, error) {
		lookups++
		if network != "ip" || host != syntheticWNSHost {
			t.Error("unexpected DNS name")
			return nil, errDeviceAccess
		}
		return []netip.Addr{public}, nil
	}, dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
		dials++
		if network != "tcp" || addr != syntheticPushIP+":443" {
			t.Error("unexpected dial")
			return nil, net.ErrClosed
		}
		c, err := (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
		if err != nil {
			return nil, err
		}
		return syntheticPushPeer{c, &net.TCPAddr{IP: net.ParseIP(syntheticPushIP), Port: 443}}, nil
	}}
	bad := x
	bad.Endpoint += "&other=x"
	conn, state := cour.open(t.Context(), g, bad)
	require.Nil(t, conn)
	require.Equal(t, "failed", state)
	require.Zero(t, lookups)
	for _, private := range []string{"127.0.0.1", "10.0.2.1", "::1", "fe80::1", "::ffff:127.0.0.1"} {
		blocked := cour
		blocked.lookup = func(context.Context, string, string) ([]netip.Addr, error) {
			return []netip.Addr{public, netip.MustParseAddr(private)}, nil
		}
		conn, state = blocked.open(t.Context(), g, x)
		require.Nil(t, conn)
		require.Equal(t, "failed", state)
		require.Zero(t, dials)
	}
	for _, tc := range []struct {
		code    int
		want    string
		seconds int
		ttl     string
	}{{201, "accepted", 5, "5"}, {307, "unknown", 620, "300"}, {410, "invalid", 65, "65"}} {
		conn, state = cour.open(t.Context(), g, x)
		require.Equal(t, "", state)
		require.NotNil(t, conn)
		locator := syntheticPushRaw(t, 32)
		status <- tc.code
		now = time.Now().UTC()
		result := conn.send(t.Context(), locator, now, now.Add(time.Duration(tc.seconds)*time.Second))
		conn.close()
		require.Equal(t, tc.want, result)
		select {
		case r := <-requests:
			require.Equal(t, tc.ttl, r.headers.Get("TTL"))
			require.True(t, locator == syntheticPushVerifyOrigin(t, r, cfg, x, user, syntheticWNSOrigin))
		default:
			t.Fatal("no local delivery")
		}
	}
	conn, state = cour.open(t.Context(), g, x)
	require.Empty(t, state)
	require.NotNil(t, conn)
	require.Equal(t, "suppressed", conn.send(t.Context(), syntheticPushRaw(t, 32), now, now.Add(999*time.Millisecond)))
	conn.close()
	require.Equal(t, 4, lookups)
	require.Equal(t, 4, dials)
	require.Empty(t, requests)
}
