package collaboration

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
	"golang.org/x/crypto/bcrypt"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority/httpgate"
)

const deviceTestSite = "https://device.example.invalid"
const deviceTestHost = syntheticPushOrigin
const deviceTestPath = deviceTestHost + "/send/"

var syntheticDeviceVAPID = sync.OnceValues(func() (*ecdh.PrivateKey, error) { return ecdh.P256().GenerateKey(rand.Reader) })
var syntheticDeviceBinding = sync.OnceValue(id)
var syntheticDeviceGeneration = sync.OnceValue(func() string { return strconv.FormatInt(time.Now().UnixMicro(), 10) })

type deviceProbe struct {
	t        *testing.T
	cfg      *config.Config
	db       *pgxpool.Pool
	handlers [2]*Handler
	stop     [2]context.CancelFunc
	servers  [2]*httptest.Server
	accounts [2]string
	tokens   [3]string
	vapid    *ecdh.PrivateKey
	password string
}

type deviceRequest struct {
	replica, actor               int
	path, key, condition, origin string
	method                       string
	input                        M
}

type deviceReply struct {
	status int
	raw    []byte
	cache  string
}

func deviceSecret(t *testing.T) *ecdh.PrivateKey {
	t.Helper()
	key, err := ecdh.P256().GenerateKey(rand.Reader)
	require.NoError(t, err)
	return key
}

func deviceEncode(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func newDeviceProbe(t *testing.T) *deviceProbe {
	t.Helper()
	return newDeviceProbeWithWorkers(t, false)
}

func newDeviceProbeWithWorkers(t *testing.T, managed bool) *deviceProbe {
	t.Helper()
	dsn := os.Getenv("WORK_DEVICE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("WORK_DEVICE_TEST_DATABASE_URL requires a disposable local Core database")
	}
	pg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(pg.ConnConfig.Host, "/") || pg.ConnConfig.Host == "127.0.0.1" || pg.ConnConfig.Host == "::1")
	require.Contains(t, pg.ConnConfig.Database, "device")
	vapid, err := syntheticDeviceVAPID()
	require.NoError(t, err)
	f := &deviceProbe{t: t, vapid: vapid, password: id()}
	for name, value := range map[string]string{
		"DATABASE_URL": dsn, "JWT_SECRET": uuid.NewString(), "WORK_ITEMS_MODE": "on", "WORK_PILOT_USERS": "*", "WORK_BINDING_SECRET": syntheticDeviceBinding(),
		"WORK_NOTICES_ENABLED": "true", "WORK_NEXT_FEATURES": "desk:on,push:on,handover:on", "WORK_NEXT_PILOT_USERS": "*", "FRONTEND_URL": deviceTestSite,
		"WORK_PUSH_VAPID_PRIVATE_KEY": deviceEncode(f.vapid.Bytes()), "WORK_PUSH_SERVICES": deviceTestPath,
		"WORK_PUSH_GENERATION": syntheticDeviceGeneration(), "WORK_PUSH_SUBJECT": "mailto:synthetic@example.invalid",
	} {
		t.Setenv(name, value)
	}
	f.cfg, err = config.Load()
	require.NoError(t, err)
	for i := range f.handlers {
		pool, err := pgxpool.New(t.Context(), dsn)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		if i == 0 {
			f.db = pool
			require.NoError(t, pool.QueryRow(t.Context(), "SELECT deployment::text FROM work_mode WHERE singleton").Scan(&f.cfg.WorkDeploymentID))
			require.NoError(t, ChangeMode(t.Context(), pool, f.cfg))
			f.exec("UPDATE work_next_policies SET mode='on' WHERE feature IN ('desk','push','handover') AND mode<>'on'")
			hash, err := bcrypt.GenerateFromPassword([]byte(f.password), bcrypt.MinCost)
			require.NoError(t, err)
			for j := range f.accounts {
				f.accounts[j] = id()
				f.exec("INSERT INTO users(id,email,display_name,password_hash) VALUES ($1,$2,'synthetic',$3)", f.accounts[j], f.accounts[j]+"@example.invalid", string(hash))
			}
			t.Cleanup(func() {
				for _, u := range f.accounts {
					_, _ = pool.Exec(context.Background(), "DELETE FROM users WHERE id=$1", u)
				}
			})
		}
		service := auth.NewService(pool, f.cfg.JWTSecret, time.Hour)
		e := echo.New()
		e.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
		e.Use(httpgate.RequireVerified(pool, nil))
		api := e.Group("/api/v1")
		mw := auth.JWTMiddlewareWithUserStatus(f.cfg.JWTSecret, auth.NewDBUserStatusChecker(pool))
		ah := auth.NewHandler(service, f.cfg)
		ah.Register(api)
		ah.RegisterProtected(api, mw)
		f.handlers[i] = NewHandler(pool, f.cfg, nil)
		require.NoError(t, f.handlers[i].Prepare(t.Context()))
		f.handlers[i].Register(api, mw)
		ctx, cancel := context.WithCancel(t.Context())
		f.stop[i] = cancel
		h := f.handlers[i]
		instance := h.NextInstanceID()
		require.True(t, isID(instance))
		if managed {
			h.StartManaged(ctx)
			t.Cleanup(func() {
				cancel()
				end, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				require.NoError(t, h.Retire(end))
			})
		} else {
			require.NoError(t, h.nextEnlist(ctx))
			var beats sync.WaitGroup
			beats.Go(func() { h.nextHeartbeat(ctx) })
			t.Cleanup(func() {
				cancel()
				beats.Wait()
				tag, err := pool.Exec(context.Background(), "UPDATE work_next_instances SET retired_at=GREATEST(clock_timestamp(),started_at) WHERE instance_id=$1 AND started_at=$2 AND retired_at IS NULL", instance, h.life.registration.started)
				require.NoError(t, err)
				require.EqualValues(t, 1, tag.RowsAffected())
			})
		}
		f.servers[i] = httptest.NewServer(e)
		t.Cleanup(f.servers[i].Close)
	}
	for who, account := range []int{0, 0, 1} {
		f.login(who, account)
	}
	return f
}

func (f *deviceProbe) exec(q string, args ...any) {
	f.t.Helper()
	_, err := f.db.Exec(f.t.Context(), q, args...)
	require.NoError(f.t, err)
}

func (f *deviceProbe) login(who, account int) {
	f.t.Helper()
	result := f.call(deviceRequest{actor: -1, path: "/auth/login", input: M{"email": f.accounts[account] + "@example.invalid", "password": f.password}}, 200)
	f.tokens[who] = str(result, "jwt")
	require.NotEmpty(f.t, f.tokens[who])
}

func (f *deviceProbe) wire(x deviceRequest) deviceReply {
	method := "GET"
	var data []byte
	if x.input != nil {
		method = "POST"
		data = canonical(x.input)
	}
	if x.method != "" {
		method = x.method
	}
	path := x.path
	if !strings.HasPrefix(path, "/auth/") && !strings.HasPrefix(path, "/collaboration/") {
		path = "/collaboration/next" + path
	}
	server := f.servers[x.replica]
	r, err := http.NewRequestWithContext(f.t.Context(), method, server.URL+"/api/v1"+path, bytes.NewReader(data))
	if err != nil {
		return deviceReply{}
	}
	if x.actor >= 0 {
		r.Header.Set("Authorization", "Bearer "+f.tokens[x.actor])
	}
	site := x.origin
	if site == "" {
		site = deviceTestSite
	}
	if site != "-" {
		r.Header.Set("Origin", site)
	}
	r.Header.Set("Content-Type", "application/json")
	if strings.HasPrefix(path, "/collaboration/next/") || path == "/collaboration/device-observations" {
		r.Header.Set("X-Collaboration-Schema", "2")
	} else if x.key != "" {
		r.Header.Set("X-Collaboration-Schema", "1")
	}
	if x.key != "" {
		r.Header.Set("Idempotency-Key", x.key)
	}
	if x.condition != "" {
		r.Header.Set("If-Match", `"`+x.condition+`"`)
	}
	response, err := server.Client().Do(r)
	if err != nil {
		return deviceReply{}
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		return deviceReply{}
	}
	return deviceReply{response.StatusCode, raw, response.Header.Get("Cache-Control")}
}

func (f *deviceProbe) call(x deviceRequest, want int) M {
	f.t.Helper()
	response := f.wire(x)
	require.Equal(f.t, want, response.status, x.path)
	if !strings.HasPrefix(x.path, "/auth/") {
		require.Contains(f.t, response.cache, "no-store")
		require.False(f.t, bytes.Contains(response.raw, []byte(deviceTestHost)))
		require.False(f.t, bytes.Contains(response.raw, []byte(deviceEncode(f.vapid.Bytes()))))
	}
	if want == 204 {
		require.Empty(f.t, response.raw)
		return nil
	}
	var result M
	require.NoError(f.t, json.Unmarshal(response.raw, &result))
	return result
}

func (f *deviceProbe) read(actor int, path string) M {
	f.t.Helper()
	return f.call(deviceRequest{actor: actor, path: path}, 200)
}

func (f *deviceProbe) ticket(who int, kind string, target, input M, condition string, want int) M {
	f.t.Helper()
	cap := f.read(who, "/capabilities?schema=2")
	window := str(obj(cap, "intent_window"), "ref")
	require.NotEmpty(f.t, window)
	var match any
	if condition != "" {
		match = condition
	}
	payload := M{"intent_id": window + "." + id(), "schema": 2, "kind": kind, "target": target, "condition": match, "input": input}
	return f.call(deviceRequest{actor: who, path: "/operations", input: payload}, want)
}

type deviceKeys struct {
	key      *ecdh.PrivateKey
	auth     []byte
	endpoint string
}

func newDeviceKeys(t *testing.T) deviceKeys {
	keys := deviceKeys{key: deviceSecret(t), auth: make([]byte, 16), endpoint: deviceTestPath + id()}
	_, err := rand.Read(keys.auth)
	require.NoError(t, err)
	return keys
}

func (k deviceKeys) input(consent string) M {
	return M{"consent_ref": consent, "subscription": M{"endpoint": k.endpoint, "expirationTime": nil,
		"keys": M{"p256dh": deviceEncode(k.key.PublicKey().Bytes()), "auth": deviceEncode(k.auth)}, "permission": "granted", "quiet": nil}}
}

func (f *deviceProbe) subscribe(who int, keys deviceKeys) M {
	f.t.Helper()
	consent := f.read(who, "/devices/consent")
	input := keys.input(str(consent, "consent_ref"))
	ticket := f.ticket(who, "device.subscribe", M{}, input, "", 201)
	request := deviceRequest{replica: 1, actor: who, path: "/devices", input: input, key: str(ticket, "key")}
	result := obj(f.call(request, 201), "result")
	require.Equal(f.t, "Z1", str(result, "revision"))
	require.True(f.t, isID(str(result, "device_id")))
	require.Len(f.t, result, 2)
	request.replica = 0
	require.Equal(f.t, result, obj(f.call(request, 200), "result"))
	orig := f.read(who, "/operations/"+str(ticket, "op_ref"))
	require.Equal(f.t, result, obj(orig, "result"))
	require.NotContains(f.t, orig, "key")
	for _, secret := range []string{keys.endpoint, deviceEncode(keys.auth), deviceEncode(keys.key.PublicKey().Bytes()), str(input, "consent_ref")} {
		require.False(f.t, strings.Contains(string(canonical(orig)), secret))
		var plaintext bool
		require.NoError(f.t, f.db.QueryRow(f.t.Context(), `SELECT EXISTS(SELECT 1 FROM work_next_operations o WHERE op_ref=$1 AND strpos(row_to_json(o)::text,$2)>0)
            OR EXISTS(SELECT 1 FROM work_device_subscriptions d WHERE device_id=$3 AND strpos(row_to_json(d)::text,$2)>0)`, ticket["op_ref"], secret, result["device_id"]).Scan(&plaintext))
		require.False(f.t, plaintext)
	}
	return result
}

func TestNextDeviceHTTPAdmissionAndRetirement(t *testing.T) {
	f := newDeviceProbe(t)
	consent := f.read(0, "/devices/consent")
	require.Equal(t, deviceTestSite, str(consent, "site"))
	require.Equal(t, deviceEncode(f.vapid.PublicKey().Bytes()), str(consent, "vapid_public_key"))
	require.Equal(t, f.cfg.WorkPushGeneration, num(consent, "credential_generation"))
	now, err := time.Parse(time.RFC3339Nano, str(consent, "server_time"))
	require.NoError(t, err)
	end, err := time.Parse(time.RFC3339Nano, str(consent, "expires_at"))
	require.NoError(t, err)
	require.WithinRange(t, end, now, now.Add(5*time.Minute))
	require.Empty(t, list(f.read(0, "/devices"), "items"))
	keys := newDeviceKeys(t)
	f.ticket(1, "device.subscribe", M{}, keys.input(str(consent, "consent_ref")), "", 403)
	f.ticket(2, "device.subscribe", M{}, keys.input(str(consent, "consent_ref")), "", 403)
	for _, path := range []string{"/devices?limit=0", "/devices?limit=101", "/devices?kind=x", "/devices?limit=1&limit=2", "/devices/consent?q=1"} {
		f.call(deviceRequest{actor: 0, path: path}, 400)
	}
	for _, change := range []func(M){
		func(m M) { m["endpoint"] = "https://127.0.0.1/path" },
		func(m M) { m["endpoint"] = deviceTestHost + "/other/path" },
		func(m M) { m["endpoint"] = deviceTestPath + "../private" },
		func(m M) { m["endpoint"] = deviceTestPath + "opaque?name=private" },
		func(m M) { m["endpoint"] = deviceTestPath + "%2Fsecret" },
		func(m M) { m["endpoint"] = "https://example.com@other.example.invalid/send/token" },
		func(m M) { m["endpoint"] = "https://example.com:8443/send/x" },
		func(m M) { m["permission"] = "denied" },
		func(m M) { m["expirationTime"] = 1 },
		func(m M) { m["quiet"] = M{"start": "24:00", "end": "06:00", "timezone": "UTC"} },
		func(m M) { m["quiet"] = M{"start": "22:00", "end": "06:00", "timezone": "Mars/Olympus"} },
		func(m M) { m["actor"] = f.accounts[1] },
		func(m M) { obj(m, "keys")["auth"] = "abcd" },
		func(m M) { obj(m, "keys")["p256dh"] = deviceEncode(make([]byte, 65)) },
	} {
		input := keys.input(str(consent, "consent_ref"))
		change(obj(input, "subscription"))
		f.ticket(0, "device.subscribe", M{}, input, "", 422)
	}
	first := f.subscribe(0, keys)
	second := f.subscribe(1, newDeviceKeys(t))
	f.ticket(2, "device.subscribe", M{}, keys.input(str(f.read(2, "/devices/consent"), "consent_ref")), "", 409)
	f.ticket(1, "device.subscribe", M{}, keys.input(str(f.read(1, "/devices/consent"), "consent_ref")), "", 409)
	page := f.read(0, "/devices?limit=1")
	require.Len(t, list(page, "items"), 1)
	require.NotEmpty(t, str(page, "next"))
	require.Len(t, list(f.read(0, "/devices?cursor="+str(page, "next")), "items"), 1)
	f.call(deviceRequest{actor: 1, path: "/devices?cursor=" + str(page, "next")}, 400)
	require.Empty(t, list(f.read(2, "/devices"), "items"))
	target := M{"device_id": first["device_id"]}
	f.ticket(2, "device.disable", target, M{}, "Z1", 404)
	f.ticket(1, "device.disable", target, M{}, "Z11", 409)
	ticket := f.ticket(1, "device.disable", target, M{}, "Z1", 201)
	disable := deviceRequest{actor: 1, path: "/devices/" + str(first, "device_id") + "/disable", input: M{}, key: str(ticket, "key"), condition: "Z1"}
	for range 2 {
		require.Equal(t, true, obj(f.call(disable, 200), "result")["disabled"])
	}
	page = f.read(1, "/devices")
	require.Len(t, list(page, "items"), 2)
	for _, row := range list(page, "items") {
		m := row.(M)
		if m["device_id"] == first["device_id"] {
			require.Equal(t, "disabled", m["state"])
			require.Equal(t, "Z2", m["revision"])
		} else {
			require.Equal(t, second["device_id"], m["device_id"])
			require.Equal(t, "active", m["state"])
		}
	}
	f.subscribe(2, keys)
	f.call(deviceRequest{actor: 1, path: "/auth/logout", input: M{}}, 204)
	var live int
	require.NoError(t, f.db.QueryRow(t.Context(), "SELECT count(*) FROM work_device_subscriptions WHERE user_id=$1 AND (state='active' OR credentials IS NOT NULL OR endpoint_digest IS NOT NULL)", f.accounts[0]).Scan(&live))
	require.Zero(t, live)
	require.Len(t, list(f.read(2, "/devices"), "items"), 1)
}

func TestNextDeviceHTTPDoesNotPromoteOldTokens(t *testing.T) {
	f := newDeviceProbe(t)
	f.read(0, "/devices/consent")
	old, err := auth.GenerateToken(f.accounts[0], f.cfg.JWTSecret, time.Hour)
	require.NoError(t, err)
	f.tokens[0] = old
	f.call(deviceRequest{actor: 0, path: "/devices/consent"}, 403)
	f.call(deviceRequest{actor: 1, path: "/devices/consent", origin: "-"}, 403)
	f.call(deviceRequest{actor: 1, path: "/devices/consent", origin: "https://other.example.invalid"}, 401)
	f.cfg.WorkNoticesEnabled = false
	f.call(deviceRequest{actor: 1, path: "/devices/consent"}, 403)
	require.NotEmpty(t, f.read(1, "/devices"))
}

func TestNextDeviceReplicaLifecycleHTTP(t *testing.T) {
	f := newDeviceProbeWithWorkers(t, true)
	request := deviceRequest{actor: 0, path: "/devices/consent"}
	login := str(f.call(request, http.StatusOK), "login_ref")
	require.NotEmpty(t, login)
	request.replica = 1
	require.Equal(t, login, str(f.call(request, http.StatusOK), "login_ref"))
	f.stop[1]()
	require.NoError(t, f.handlers[1].Retire(t.Context()))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_next_instances WHERE instance_id=$1 AND retired_at IS NOT NULL", f.handlers[1].NextInstanceID()))
	f.call(request, http.StatusServiceUnavailable)
	request.replica = 0
	require.Equal(t, login, str(f.call(request, http.StatusOK), "login_ref"))
}
