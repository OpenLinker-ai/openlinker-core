package collaboration

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/hkdf"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"net/mail"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

type deviceCredentials struct {
	Endpoint string `json:"endpoint"`
	P256DH   string `json:"p256dh"`
	Auth     string `json:"auth"`
}

type pushAccess struct {
	key             *ecdsa.PrivateKey
	public, subject string
	generation      int64
	prefixes        []string
}

var devicePrefix = regexp.MustCompile(`^/([A-Za-z0-9_-][A-Za-z0-9._-]*/)*$`)
var deviceToken = regexp.MustCompile(`^[A-Za-z0-9_~-][A-Za-z0-9._~:-]*$`)

const deviceWindowsPush = "wns-webpush-v1"

var deviceWindowsRoute = regexp.MustCompile(`^[a-z][a-z0-9-]{0,61}[a-z0-9]$`)
var deviceWindowsToken = regexp.MustCompile(`^([A-Za-z0-9_-]|%2[bBfF]){16,}(=|%3[dD]){0,2}$`)
var errDeviceAccess = errors.New("device push unavailable")

func deviceWindowsEndpoint(raw string) bool {
	resource, ok := strings.CutPrefix(raw, "https://")
	if !ok {
		return false
	}
	route, token, ok := strings.Cut(resource, ".notify.windows.com/w/?token=")
	return ok && !strings.HasPrefix(route, "xn--") && deviceWindowsRoute.MatchString(route) && deviceWindowsToken.MatchString(token)
}

func deviceBytes(text string, size int) ([]byte, error) {
	if len(text) != base64.RawURLEncoding.EncodedLen(size) {
		return nil, errDeviceAccess
	}
	b, err := base64.RawURLEncoding.Strict().DecodeString(text)
	if err != nil || len(b) != size {
		return nil, errDeviceAccess
	}
	return b, nil
}

func newPushAccess(cfg *config.Config) (*pushAccess, error) {
	if cfg == nil || cfg.WorkPushGeneration <= 0 || !strings.HasPrefix(cfg.WorkPushSubject, "mailto:") ||
		len(cfg.WorkPushSubject) > 254 || len(cfg.WorkPushServices) > 4096 {
		return nil, errDeviceAccess
	}
	address := strings.TrimPrefix(cfg.WorkPushSubject, "mailto:")
	contact, err := mail.ParseAddress(address)
	if err != nil || contact.Address != address || contact.Name != "" || strings.ContainsAny(address, "?#%<>\r\n\t ") {
		return nil, errDeviceAccess
	}
	raw, err := deviceBytes(cfg.WorkPushVAPIDPrivateKey, 32)
	if err != nil {
		return nil, errDeviceAccess
	}
	k, err := ecdsa.ParseRawPrivateKey(elliptic.P256(), raw)
	if err != nil {
		return nil, errDeviceAccess
	}
	pub, err := k.PublicKey.Bytes()
	if err != nil {
		return nil, errDeviceAccess
	}
	g := &pushAccess{key: k, generation: cfg.WorkPushGeneration, public: base64.RawURLEncoding.EncodeToString(pub), subject: cfg.WorkPushSubject}
	seen := map[string]bool{}
	for prefix := range strings.SplitSeq(cfg.WorkPushServices, ",") {
		prefix = strings.TrimSpace(prefix)
		if seen[prefix] || len(g.prefixes) >= 16 {
			return nil, errDeviceAccess
		}
		seen[prefix] = true
		if prefix == deviceWindowsPush {
			g.prefixes = append(g.prefixes, prefix)
			continue
		}
		u, err := url.Parse(prefix)
		if err != nil || u.Scheme != "https" || !strings.Contains(u.Hostname(), ".") || len(prefix) > 512 ||
			!devicePrefix.MatchString(u.Path) || u.User != nil || u.Opaque != "" || u.RawPath != "" {
			return nil, errDeviceAccess
		}
		host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
		if host == "notify.windows.com" || strings.HasSuffix(host, ".notify.windows.com") {
			return nil, errDeviceAccess
		}
		if _, err = netip.ParseAddr(u.Hostname()); err == nil {
			return nil, errDeviceAccess
		}
		origin := "https://" + u.Host
		if config.WebLoginOrigin(origin, origin, "") != origin || prefix != origin+u.Path {
			return nil, errDeviceAccess
		}
		g.prefixes = append(g.prefixes, prefix)
	}
	return g, nil
}

func (g *pushAccess) valid(sub deviceCredentials) bool {
	if g == nil || len(sub.Endpoint) > 3072 || sub.P256DH == g.public {
		return false
	}
	pub, err := deviceBytes(sub.P256DH, 65)
	if err != nil {
		return false
	}
	if _, err = ecdh.P256().NewPublicKey(pub); err != nil {
		return false
	}
	if _, err = deviceBytes(sub.Auth, 16); err != nil {
		return false
	}
	for _, prefix := range g.prefixes {
		if prefix == deviceWindowsPush {
			if deviceWindowsEndpoint(sub.Endpoint) {
				return true
			}
			continue
		}
		if rest, ok := strings.CutPrefix(sub.Endpoint, prefix); ok && deviceToken.MatchString(rest) {
			return true
		}
	}
	return false
}

func (g *pushAccess) vapid(origin string, at time.Time) (string, error) {
	token := jwt.NewWithClaims(jwt.SigningMethodES256, jwt.MapClaims{"aud": origin, "sub": g.subject, "exp": at.Add(time.Hour).Unix()})
	proof, err := token.SignedString(g.key)
	if err != nil {
		return "", errDeviceAccess
	}
	return "vapid t=" + proof + ", k=" + g.public, nil
}

func devicePayload(sub deviceCredentials, locator string) ([]byte, error) {
	if _, err := deviceBytes(locator, 32); err != nil {
		return nil, errDeviceAccess
	}
	public, err := deviceBytes(sub.P256DH, 65)
	if err != nil {
		return nil, errDeviceAccess
	}
	ua, err := ecdh.P256().NewPublicKey(public)
	if err != nil {
		return nil, errDeviceAccess
	}
	auth, err := deviceBytes(sub.Auth, 16)
	if err != nil {
		return nil, errDeviceAccess
	}
	sender, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		return nil, errDeviceAccess
	}
	secret, err := sender.ECDH(ua)
	if err != nil {
		return nil, errDeviceAccess
	}
	ephemeral := sender.PublicKey().Bytes()
	info := "WebPush: info\x00" + string(public) + string(ephemeral)
	ikm, err := hkdf.Key(sha256.New, secret, auth, info, 32)
	if err != nil {
		return nil, errDeviceAccess
	}
	salt := make([]byte, 16)
	if _, err = rand.Read(salt); err != nil {
		return nil, errDeviceAccess
	}
	cek, err := hkdf.Key(sha256.New, ikm, salt, "Content-Encoding: aes128gcm\x00", 16)
	if err != nil {
		return nil, errDeviceAccess
	}
	nonce, err := hkdf.Key(sha256.New, ikm, salt, "Content-Encoding: nonce\x00", 12)
	if err != nil {
		return nil, errDeviceAccess
	}
	block, err := aes.NewCipher(cek)
	if err != nil {
		return nil, errDeviceAccess
	}
	seal, err := cipher.NewGCM(block)
	if err != nil {
		return nil, errDeviceAccess
	}
	plain, err := json.Marshal(map[string]string{"type": "workbench", "locator": locator})
	if err != nil {
		return nil, errDeviceAccess
	}
	header := binary.BigEndian.AppendUint32(salt, 4096)
	header = append(header, byte(len(ephemeral)))
	header = append(header, ephemeral...)
	return seal.Seal(header, nonce, append(plain, 2), nil), nil
}
