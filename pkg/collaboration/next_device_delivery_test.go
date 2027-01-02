package collaboration

import (
	"context"
	"crypto/ecdh"
	"crypto/x509"
	"encoding/base64"
	"errors"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func (f *deviceProbe) notice() string {
	f.t.Helper()
	ctx := f.t.Context()
	tx, err := f.db.Begin(ctx)
	require.NoError(f.t, err)
	defer tx.Rollback(ctx)
	c := &command{tx: tx, ctx: ctx, pool: f.db, cfg: f.cfg, actor: f.accounts[0], epoch: 1, eligible: true, realm: "work", nextInstance: f.handlers[0].NextInstanceID()}
	require.NoError(f.t, c.loadMode(" FOR SHARE", false))
	require.NoError(f.t, inboxMode(c))
	fixture := &inboxFixture{t: f.t, c: c, user: c.actor}
	fixture.newOpen(id(), c.now.Add(72*time.Hour))
	jobs := fixture.claim(1)
	require.Len(f.t, jobs, 1)
	require.NoError(f.t, inboxConsume(c, jobs[0]))
	var notice string
	require.NoError(f.t, tx.QueryRow(ctx, `SELECT n.notice_ref::text FROM work_next_notices n
        JOIN work_desk_occurrences o ON o.action_ref=n.action_ref
        WHERE o.legacy_id=$1 AND n.stage=0 ORDER BY n.created_at LIMIT 1`, jobs[0].entry).Scan(&notice))
	require.NoError(f.t, tx.Commit(ctx))
	return notice
}

func (f *deviceProbe) count(q string, args ...any) int {
	f.t.Helper()
	var n int
	require.NoError(f.t, f.db.QueryRow(f.t.Context(), q, args...).Scan(&n))
	return n
}

func (f *deviceProbe) state(notice, state string) int {
	f.t.Helper()
	return f.count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1 AND state=$2", notice, state)
}

func (f *deviceProbe) repeatNotice(ref string) error {
	return pgx.BeginFunc(f.t.Context(), f.db, func(tx pgx.Tx) error {
		c := &command{ctx: f.t.Context(), tx: tx, pool: f.db, cfg: f.cfg, actor: f.accounts[1], epoch: 1, eligible: true, realm: "work", nextInstance: f.handlers[1].NextInstanceID()}
		if err := c.loadMode(" FOR SHARE", false); err != nil {
			return err
		}
		return queueDeviceNotice(c, ref)
	})
}

func (f *deviceProbe) worker(server *syntheticPushServer, index int) deviceDeliveryWorker {
	return deviceDeliveryWorker{handler: f.handlers[index], courier: server.courier()}
}

func (f *deviceProbe) step(worker deviceDeliveryWorker, want bool) {
	f.t.Helper()
	ok, err := worker.step(f.t.Context())
	require.NoError(f.t, err)
	require.Equal(f.t, want, ok)
}

func (f *deviceProbe) readPush(s *syntheticPushServer, keys deviceKeys) string {
	f.t.Helper()
	select {
	case r := <-s.requests:
		sub := deviceCredentials{Endpoint: keys.endpoint, Auth: deviceEncode(keys.auth), P256DH: deviceEncode(keys.key.PublicKey().Bytes())}
		return syntheticPushVerify(f.t, r, f.cfg, sub, keys.key)
	case <-time.After(2 * time.Second):
		f.t.Fatal("local push service was not contacted")
	}
	return ""
}

func TestNextDeviceDispatchObservationsHTTP(t *testing.T) {
	f := newDeviceProbe(t)
	s := newSyntheticPushServer(t)
	key := newDeviceKeys(t)
	empty := f.notice()
	first := f.subscribe(0, key)
	require.NoError(t, f.repeatNotice(empty))
	require.Zero(t, f.state(empty, "queued"))
	notice := f.notice()
	require.Equal(t, 1, f.state(notice, "queued"))
	f.subscribe(1, newDeviceKeys(t))
	for range 2 {
		require.NoError(t, f.repeatNotice(notice))
	}
	require.Equal(t, 1, f.state(notice, "queued"))
	f.tokens[0] = str(f.call(deviceRequest{actor: 0, path: "/auth/refresh", input: M{}}, 200), "jwt")
	f.step(f.worker(s, 0), true)
	locator := f.readPush(s, key)
	f.step(f.worker(s, 1), false)
	require.Equal(t, 1, f.state(notice, "accepted"))
	require.Equal(t, 1, f.count(`SELECT count(*) FROM work_delivery_queue
        WHERE notice_ref=$1 AND device_id=$2 AND accepted_at IS NOT NULL AND delivered_at IS NULL
        AND clicked_at IS NULL AND action_completed_at IS NULL AND lease_until IS NULL
        AND strpos(row_to_json(work_delivery_queue)::text,$3)=0`, notice, first["device_id"], locator))
	click := deviceRequest{actor: 1, path: "/collaboration/device-observations", input: M{"event": "clicked", "locator": locator}}
	f.call(click, 204)
	click.actor = 2
	f.call(click, 204)
	require.Zero(t, f.count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1 AND clicked_at IS NOT NULL", notice))
	click.actor = 0
	click.input["event"] = "delivered"
	f.call(click, 400)
	click.input["event"] = "clicked"
	for range 2 {
		f.call(click, 204)
	}
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1 AND clicked_at IS NOT NULL AND delivered_at IS NULL AND action_completed_at IS NULL", notice))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_next_notices WHERE notice_ref=$1 AND read_at IS NULL AND revision=1", notice))
	require.EqualValues(t, 1, s.calls.Load())
}

func TestNextDevicePerEndpointAndRetriesPG(t *testing.T) {
	f := newDeviceProbe(t)
	s := newSyntheticPushServer(t)
	f.subscribe(0, newDeviceKeys(t))
	f.subscribe(1, newDeviceKeys(t))
	notice := f.notice()
	require.Equal(t, 2, f.state(notice, "queued"))
	s.status.Store(410)
	f.step(f.worker(s, 0), true)
	s.status.Store(201)
	f.step(f.worker(s, 1), true)
	require.Equal(t, 1, f.state(notice, "failed"))
	require.Equal(t, 1, f.state(notice, "accepted"))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_device_subscriptions WHERE user_id=$1 AND state='disabled' AND credentials IS NULL AND endpoint_digest IS NULL", f.accounts[0]))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_device_subscriptions WHERE user_id=$1 AND state='active'", f.accounts[0]))
	f.step(f.worker(s, 1), false)
	notice = f.notice()
	require.Equal(t, 1, f.state(notice, "queued"))
	w := f.worker(s, 0)
	w.courier.dial = func(context.Context, string, string) (net.Conn, error) { return nil, context.DeadlineExceeded }
	for attempt, minutes := range []int{1, 5, 15} {
		f.step(w, true)
		var seconds int
		require.NoError(t, f.db.QueryRow(t.Context(), "SELECT round(extract(epoch FROM next_at-last_attempt_at))::integer FROM work_delivery_queue WHERE notice_ref=$1 AND state='queued' AND attempts=$2", notice, attempt+1).Scan(&seconds))
		require.Equal(t, 60*minutes, seconds)
		f.step(w, false)
		f.exec("UPDATE work_delivery_queue SET next_at=clock_timestamp() WHERE notice_ref=$1", notice)
	}
	f.step(w, true)
	require.Equal(t, 1, f.state(notice, "failed"))
	f.step(f.worker(s, 1), false)
	require.EqualValues(t, 2, s.calls.Load())
	notice = f.notice()
	s.status.Store(0)
	f.step(f.worker(s, 0), true)
	require.Equal(t, 1, f.state(notice, "unknown"))
	f.step(f.worker(s, 1), false)
	require.EqualValues(t, 3, s.calls.Load())
}

func TestNextDeviceDeliveryRefreshesAuthorityPG(t *testing.T) {
	for _, kind := range []string{"logout", "password", "kill", "pilot", "restore", "preferences", "deadline", "quiet", "credentials", "key", "superseded"} {
		t.Run(kind, func(t *testing.T) {
			f := newDeviceProbe(t)
			s := newSyntheticPushServer(t)
			result := f.subscribe(0, newDeviceKeys(t))
			notice := f.notice()
			require.Equal(t, 1, f.state(notice, "queued"))
			w := f.worker(s, 0)
			lease, err := w.claim(t.Context())
			require.NoError(t, err)
			require.NotNil(t, lease)
			ok, err := w.authorize(t.Context(), lease, false)
			require.NoError(t, err)
			require.True(t, ok)
			switch kind {
			case "logout":
				f.call(deviceRequest{actor: 0, path: "/auth/logout", input: M{}}, 204)
			case "password":
				f.exec("UPDATE users SET token_version=token_version+1 WHERE id=$1", f.accounts[0])
			case "kill":
				f.exec("UPDATE work_next_policies SET mode='disabled' WHERE feature='push'")
				f.exec("UPDATE work_next_policies SET mode='on' WHERE feature='push'")
			case "pilot":
				f.exec("INSERT INTO work_next_members(user_id,enabled) VALUES($1,false) ON CONFLICT(user_id) DO UPDATE SET enabled=false", f.accounts[0])
				f.exec("UPDATE work_next_members SET enabled=true WHERE user_id=$1", f.accounts[0])
			case "restore":
				f.exec("UPDATE work_mode SET verified=false WHERE singleton")
				f.exec("UPDATE work_mode SET incarnation=incarnation+1,verified=true WHERE singleton")
			case "preferences":
				window := str(f.read(0, "/collaboration/capabilities"), "intent_window")
				input := M{"type": "subscribe", "value": false}
				ticket := f.call(deviceRequest{path: "/collaboration/operations", input: M{
					"schema": 1, "intent_id": window + "." + id(), "kind": "preference.set", "condition": "P0",
					"target": M{"subject": "subscribe"}, "input": input,
				}}, 201)
				f.call(deviceRequest{replica: 1, method: "PUT", path: "/collaboration/preferences/subscribe", input: input, key: str(ticket, "key"), condition: "P0"}, 200)
				require.Equal(t, 1, f.count("SELECT count(*) FROM work_inbox_users WHERE user_id=$1 AND NOT subscribed AND enabled_from IS NULL", f.accounts[0]))
			case "deadline":
				f.exec("UPDATE work_delivery_queue SET not_after=clock_timestamp() WHERE notice_ref=$1", notice)
			case "quiet":
				f.exec("UPDATE work_device_subscriptions SET quiet_start=to_char(clock_timestamp() AT TIME ZONE 'UTC' - interval '1 hour','HH24:MI'),quiet_end=to_char(clock_timestamp() AT TIME ZONE 'UTC' + interval '1 hour','HH24:MI'),quiet_zone='UTC' WHERE device_id=$1", result["device_id"])
			case "credentials":
				f.exec("UPDATE work_device_subscriptions SET credentials=set_byte(credentials,0,get_byte(credentials,0)#1) WHERE device_id=$1", result["device_id"])
			case "key":
				cfg := *f.cfg
				cfg.WorkPushGeneration++
				h := *w.handler
				h.cfg = &cfg
				w.handler = &h
			case "superseded":
				f.exec("UPDATE work_delivery_queue SET lease_until=clock_timestamp() WHERE notice_ref=$1", notice)
			}
			ok, err = w.authorize(t.Context(), lease, true)
			require.NoError(t, err)
			require.False(t, ok)
			require.EqualValues(t, 0, s.calls.Load())
			require.Zero(t, f.state(notice, "sending"))
			require.Zero(t, f.state(notice, "accepted"))
			if kind == "superseded" {
				f.step(f.worker(s, 1), true)
				require.Equal(t, 1, f.state(notice, "accepted"))
			}
		})
	}
}

func TestNextDeviceTwoReplicaRacePG(t *testing.T) {
	f := newDeviceProbe(t)
	s := newSyntheticPushServer(t)
	f.subscribe(0, newDeviceKeys(t))
	winners := [2]int{}
	for i := range 100 {
		n := f.notice()
		require.Equal(t, 1, f.state(n, "queued"))
		var wg sync.WaitGroup
		begin := make(chan struct{})
		got := [2]bool{}
		errs := [2]error{}
		for replica := range 2 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-begin
				got[replica], errs[replica] = f.worker(s, replica).step(t.Context())
			}()
		}
		close(begin)
		wg.Wait()
		for _, err := range errs {
			require.NoError(t, err)
		}
		require.NotEqual(t, got[0], got[1])
		if got[0] {
			winners[0]++
		} else {
			winners[1]++
		}
		require.Equal(t, 1, f.state(n, "accepted"))
		require.EqualValues(t, i+1, s.calls.Load())
	}
	t.Logf("replicas=2 races=100 independent_tls_requests=%d claimed=%v", s.calls.Load(), winners)
}

func TestNextDeviceProcessExitPG(t *testing.T) {
	if step := os.Getenv("WORK_DEVICE_SYNTHETIC_EXIT"); step != "" {
		deviceExitChild(t, step)
		return
	}
	f := newDeviceProbe(t)
	s := newSyntheticPushServer(t)
	f.subscribe(0, newDeviceKeys(t))
	for _, step := range []string{"claimed", "authorized", "accepted", "recorded"} {
		n := f.notice()
		before := s.calls.Load()
		child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestNextDeviceProcessExitPG$", "-test.count=1")
		child.Env = append(os.Environ(), "WORK_DEVICE_SYNTHETIC_EXIT="+step, "WORK_DEVICE_SYNTHETIC_ADDR="+s.server.Listener.Addr().String(), "WORK_DEVICE_SYNTHETIC_CERT="+base64.RawStdEncoding.EncodeToString(s.server.Certificate().Raw), "WORK_DEVICE_SYNTHETIC_INSTANCE="+f.handlers[0].NextInstanceID())
		err := child.Run()
		var exited *exec.ExitError
		require.ErrorAs(t, err, &exited)
		require.Equal(t, 73, exited.ExitCode(), step)
		f.exec("UPDATE work_delivery_queue SET lease_until=clock_timestamp() WHERE notice_ref=$1 AND state IN ('leased','sending')", n)
		w := f.worker(s, 1)
		for range 2 {
			_, err = w.step(t.Context())
			require.NoError(t, err)
		}
		if step == "claimed" || step == "recorded" {
			require.Equal(t, 1, f.state(n, "accepted"))
		} else {
			require.Equal(t, 1, f.state(n, "unknown"))
		}
		delta := s.calls.Load() - before
		if step == "authorized" {
			require.Zero(t, delta)
		} else {
			require.EqualValues(t, 1, delta)
		}
		t.Logf("process_exit=%s independent_tls_requests=%d recovered_without_duplicate=true", step, delta)
	}
}

func deviceExitChild(t *testing.T, step string) {
	t.Helper()
	dsn := os.Getenv("WORK_DEVICE_TEST_DATABASE_URL")
	parsed, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(parsed.ConnConfig.Host, "/") || parsed.ConnConfig.Host == "127.0.0.1" || parsed.ConnConfig.Host == "::1")
	require.Contains(t, parsed.ConnConfig.Database, "device")
	pool, err := pgxpool.New(t.Context(), dsn)
	require.NoError(t, err)
	defer pool.Close()
	cfg, err := config.Load()
	require.NoError(t, err)
	h := NewHandler(pool, cfg, nil).WithNextInstance(os.Getenv("WORK_DEVICE_SYNTHETIC_INSTANCE"))
	address := os.Getenv("WORK_DEVICE_SYNTHETIC_ADDR")
	target, err := netip.ParseAddrPort(address)
	require.NoError(t, err)
	require.True(t, target.Addr().IsLoopback())
	der, err := base64.RawStdEncoding.DecodeString(os.Getenv("WORK_DEVICE_SYNTHETIC_CERT"))
	require.NoError(t, err)
	cert, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	w := deviceDeliveryWorker{handler: h, courier: deviceCourier{roots: roots,
		lookup: func(context.Context, string, string) ([]netip.Addr, error) {
			return []netip.Addr{netip.MustParseAddr(syntheticPushIP)}, nil
		},
		dial: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if addr != syntheticPushIP+":443" {
				return nil, errors.New("invalid synthetic pin")
			}
			conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", target.String())
			if err != nil {
				return nil, err
			}
			return syntheticPushPeer{conn, &net.TCPAddr{IP: net.ParseIP(syntheticPushIP), Port: 443}}, nil
		},
	}}
	lease, err := w.claim(t.Context())
	require.NoError(t, err)
	require.NotNil(t, lease)
	if step == "claimed" {
		os.Exit(73)
	}
	ok, err := w.authorize(t.Context(), lease, false)
	require.NoError(t, err)
	require.True(t, ok)
	conn, state := w.courier.open(t.Context(), lease.grant, lease.credentials)
	require.Empty(t, state)
	ok, err = w.authorize(t.Context(), lease, true)
	require.NoError(t, err)
	require.True(t, ok)
	if step == "authorized" {
		os.Exit(73)
	}
	result := conn.send(t.Context(), lease.locator, lease.releasedAt, lease.until)
	conn.close()
	require.Equal(t, "accepted", result)
	if step == "accepted" {
		os.Exit(73)
	}
	require.Equal(t, "recorded", step)
	require.NoError(t, w.finish(t.Context(), lease, result))
	os.Exit(73)
}

func TestNextDeviceBindingAndCredentialRotationHTTP(t *testing.T) {
	f := newDeviceProbe(t)
	k := newDeviceKeys(t)
	consent := f.read(0, "/devices/consent")
	msg := k.input(str(consent, "consent_ref"))
	expires := time.Now().Add(45 * time.Minute).UnixMilli()
	obj(msg, "subscription")["expirationTime"] = expires
	ticket := f.ticket(0, "device.subscribe", M{}, msg, "", 201)
	req := deviceRequest{actor: 0, path: "/devices", key: str(ticket, "key"), input: msg}
	result := obj(f.call(req, 201), "result")
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_device_subscriptions WHERE device_id=$1 AND expires_at=$2", result["device_id"], time.UnixMilli(expires)))
	other := newDeviceKeys(t)
	f.ticket(0, "device.subscribe", M{}, other.input(str(consent, "consent_ref")), "", 409)
	token := str(f.read(0, "/devices/consent"), "consent_ref")
	parts := strings.Split(token, ".")
	require.Len(t, parts, 3)
	v, err := strconv.ParseInt(parts[0], 10, 64)
	require.NoError(t, err)
	f.ticket(0, "device.subscribe", M{}, other.input(strconv.FormatInt(v+1, 10)+"."+parts[1]+"."+parts[2]), "", 403)
	previous := f.cfg.WorkPushGeneration
	f.cfg.WorkPushGeneration++
	page := f.read(0, "/devices")
	require.Equal(t, "rotated", list(page, "items")[0].(M)["state"])
	f.ticket(0, "device.subscribe", M{}, other.input(token), "", 403)
	f.cfg.WorkPushGeneration = previous
	pub, err := ecdh.P256().NewPublicKey(k.key.PublicKey().Bytes())
	require.NoError(t, err)
	require.NotNil(t, pub)
}
