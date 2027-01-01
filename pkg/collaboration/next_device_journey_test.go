package collaboration

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type deviceJourney struct {
	*deviceProbe
	receiver *syntheticPushServer
}

type journeyOffer struct {
	id, ref, legacy string
}

func (j deviceJourney) commit(actor int, kind, path string, target M, condition string, input M, status int) M {
	j.t.Helper()
	window := str(j.read(actor, "/collaboration/capabilities"), "intent_window")
	require.NotEmpty(j.t, window)
	var match any
	if condition != "" {
		match = condition
	}
	ticket := j.call(deviceRequest{actor: actor, path: "/collaboration/operations", input: M{
		"intent_id": window + "." + id(), "kind": kind, "schema": 1,
		"target": target, "condition": match, "input": input,
	}}, 201)
	if kind == "item.create" {
		input["create_id"] = ticket["create_id"]
	}
	r := j.call(deviceRequest{actor: actor, replica: 1, key: str(ticket, "key"), condition: condition, path: "/collaboration" + path, input: input}, status)
	require.Equal(j.t, "committed", r["state"])
	require.True(j.t, ticket["op_ref"] == r["op_ref"])
	return obj(r, "result")
}

func (j deviceJourney) verifiedOffer(issuer, applicant int, slot string) (string, string, string) {
	j.t.Helper()
	created := j.commit(issuer, "item.create", "/items", M{}, "", M{"create_id": nil, "draft": workTestDraft()}, 201)
	item := str(created, "item_id")
	path := "/items/" + item
	detail := j.read(issuer, "/collaboration"+path)
	require.Equal(j.t, 1, len(list(detail, "terms")))
	owner := str(list(detail, "terms")[0].(M), "term_id")
	target := M{"item_id": item}
	j.commit(issuer, "item.publish", path+"/publish", target, "J1", M{"owner_term": owner, "mode": "request",
		"policy": "independent", "initial_reviewer": "pending", "brief_ref": detail["brief_ref"], "extensions": M{}}, 200)
	revision := str(j.read(issuer, "/collaboration"+path), "revision")
	issued := j.commit(issuer, "offer.issue", path+"/offers", target, revision, M{
		"owner_term": owner, "slot": slot, "incumbent": nil, "reason_code": "vacancy", "replace": nil,
	}, 201)
	offer := str(issued, "offer_id")
	j.commit(applicant, "offer.apply", "/offers/apply", M{}, "", M{"token": issued["fragment"]}, 200)
	pending := j.read(applicant, "/collaboration/offers/"+offer)
	j.commit(issuer, "offer.verify", "/offers/"+offer+"/verify", M{"offer_id": offer}, "F2", M{
		"owner_term": owner, "slot": slot, "applicant_ref": pending["applicant_ref"], "check_code": pending["check_code"],
	}, 200)
	return item, owner, offer
}

func (j deviceJourney) accept(actor int, id, slot string) string {
	j.t.Helper()
	offer := j.read(actor, "/collaboration/offers/"+id)
	accepted := j.commit(actor, "offer.accept", "/offers/"+id+"/accept", M{"offer_id": id}, "F3", M{
		"slot": slot, "brief_ref": offer["brief_ref"], "effects_ref": offer["effects_ref"],
	}, 200)
	term := str(accepted, "term_id")
	require.True(j.t, isID(term))
	return term
}

func (j deviceJourney) invite(devices int) journeyOffer {
	t := j.t
	t.Helper()
	item, _, offer := j.verifiedOffer(2, 1, "R1")
	for _, h := range j.handlers {
		require.NoError(t, h.Tick(t.Context()))
	}
	var ref, legacy string
	require.NoError(t, j.db.QueryRow(t.Context(), `SELECT n.notice_ref::text,n.legacy_id::text FROM work_next_notices n
		JOIN work_desk_occurrences o ON o.action_ref=n.action_ref
		JOIN work_inbox_entries e ON e.id=o.legacy_id
		WHERE e.item_id=$1 AND n.user_id=$2 AND n.stage=0 AND e.kind='accept_offer'`, item, j.accounts[0]).Scan(&ref, &legacy))
	found := 0
	for _, raw := range list(j.read(1, "/collaboration/notices"), "items") {
		if m := raw.(M); str(m, "notice_id") == legacy && m["read_at"] == nil {
			found++
		}
	}
	require.Equal(t, 1, found)
	require.Equal(t, devices, j.state(ref, "queued"))
	intents := j.count("SELECT count(*) FROM work_device_intents WHERE notice_ref=$1", ref)
	if devices == 0 {
		require.Zero(t, intents)
	} else {
		require.Equal(t, 1, intents)
		require.NoError(t, j.repeatNotice(ref))
	}
	require.Equal(t, devices, j.count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1", ref))
	return journeyOffer{id: offer, ref: ref, legacy: legacy}
}

func (j deviceJourney) readAndAccept(o journeyOffer, devices int) {
	t := j.t
	t.Helper()
	require.Equal(t, 1, j.count("SELECT count(*) FROM work_notices WHERE id=$1 AND read_at IS NULL AND version=1", o.legacy))
	r := j.commit(1, "notice.read", "/notices/"+o.legacy+"/read", M{"notice_id": o.legacy}, "N1", M{}, 200)
	require.Equal(t, "processed", r["outcome"])
	require.NotNil(t, j.read(1, "/collaboration/notices/"+o.legacy)["read_at"])
	var read time.Time
	require.NoError(t, j.db.QueryRow(t.Context(), "SELECT read_at FROM work_notices WHERE id=$1 AND read_at IS NOT NULL AND version=2", o.legacy).Scan(&read))
	require.Zero(t, j.count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1 AND action_completed_at IS NOT NULL", o.ref))
	j.accept(1, o.id, "R1")
	require.Zero(t, j.count("SELECT count(*) FROM work_notices WHERE id=$1", o.legacy))
	require.Equal(t, devices, j.count(`SELECT count(*) FROM work_delivery_queue
		WHERE notice_ref=$1 AND action_completed_at>=$2 AND delivered_at IS NULL`, o.ref, read))
	if devices > 0 {
		require.NoError(t, j.repeatNotice(o.ref))
	} else {
		require.Zero(t, j.count("SELECT count(*) FROM work_device_intents WHERE notice_ref=$1", o.ref))
	}
	j.step(j.worker(j.receiver, 1), false)
}

func (j deviceJourney) disable(actor int, device string) {
	j.t.Helper()
	ticket := j.ticket(actor, "device.disable", M{"device_id": device}, M{}, "Z1", 201)
	r := j.call(deviceRequest{actor: actor, path: "/devices/" + device + "/disable", key: str(ticket, "key"), condition: "Z1", input: M{}}, 200)
	require.Equal(j.t, true, obj(r, "result")["disabled"])
}

func (j deviceJourney) subscribeQuiet(actor int) string {
	t := j.t
	t.Helper()
	consent := j.read(actor, "/devices/consent")
	now, err := time.Parse(time.RFC3339Nano, str(consent, "server_time"))
	require.NoError(t, err)
	quiet := newDeviceKeys(t).input(str(consent, "consent_ref"))
	obj(quiet, "subscription")["quiet"] = M{"start": now.UTC().Add(-time.Hour).Format("15:04"),
		"end": now.UTC().Add(time.Hour).Format("15:04"), "timezone": "UTC"}
	ticket := j.ticket(actor, "device.subscribe", M{}, quiet, "", 201)
	r := j.call(deviceRequest{actor: actor, path: "/devices", input: quiet, key: str(ticket, "key")}, 201)
	return str(obj(r, "result"), "device_id")
}

func (j deviceJourney) quietAndInvalid() {
	t := j.t
	t.Helper()
	b := newDeviceKeys(t)
	da := j.subscribeQuiet(0)
	db := str(j.subscribe(1, b), "device_id")
	o := j.invite(2)
	j.receiver.status.Store(410)
	for i := range 2 {
		j.step(j.worker(j.receiver, i), true)
	}
	j.readPush(j.receiver, b)
	require.EqualValues(t, 1, j.receiver.calls.Load())
	require.Equal(t, 1, j.count("SELECT count(*) FROM work_delivery_queue WHERE device_id=$1 AND notice_ref=$2 AND state='suppressed' AND released_at IS NULL", da, o.ref))
	require.Equal(t, 1, j.count("SELECT count(*) FROM work_delivery_queue WHERE device_id=$1 AND notice_ref=$2 AND state='failed' AND attempts=1", db, o.ref))
	require.Equal(t, 1, j.count("SELECT count(*) FROM work_device_subscriptions WHERE device_id=$1 AND state='disabled' AND credentials IS NULL AND endpoint_digest IS NULL", db))
	require.Equal(t, 1, j.count("SELECT count(*) FROM work_device_subscriptions WHERE device_id=$1 AND state='active'", da))
	j.readAndAccept(o, 2)
	j.disable(0, da)
	t.Log("phase=quiet_and_invalid attempts=1 suppressed=1 invalid=1 completed=2")
}

func (j deviceJourney) prepareOffline(ref string) func(string) {
	t := j.t
	t.Helper()
	server := httptest.NewTLSServer(j.servers[0].Config.Handler)
	t.Cleanup(server.Close)
	client := server.Client()
	jar, err := cookiejar.New(nil)
	require.NoError(t, err)
	client.Jar = jar
	control := func(op string, input M, expected string) {
		t.Helper()
		r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/api/v1/auth/login-revocations/"+op, bytes.NewReader(canonical(input)))
		require.NoError(t, err)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Origin", deviceTestSite)
		r.Header.Set("Sec-Fetch-Site", "same-origin")
		if op == "prepare" {
			r.Header.Set("Authorization", "Bearer "+j.tokens[0])
		}
		res, err := client.Do(r)
		require.NoError(t, err)
		defer res.Body.Close()
		require.Equal(t, 204, res.StatusCode)
		require.Contains(t, res.Header.Get("Cache-Control"), "no-store")
		require.Equal(t, expected, res.Header.Get("X-Revocation-State"))
		if expected == "unconfirmed" {
			require.Zero(t, len(res.Cookies()))
			return
		}
		require.Equal(t, 1, len(res.Cookies()))
		c := res.Cookies()[0]
		require.True(t, c.Name == "__Secure-ol-revoke-"+ref && c.Secure && c.HttpOnly && c.SameSite == http.SameSiteStrictMode)
		require.True(t, (op == "prepare" && c.MaxAge > 0) || (op == "consume" && c.MaxAge < 0))
	}
	control("prepare", M{}, "")
	return func(expected string) {
		t.Helper()
		control("consume", M{"login_ref": ref}, expected)
	}
}

func (j deviceJourney) observe(actor int, locator string) {
	j.t.Helper()
	j.call(deviceRequest{replica: 1, actor: actor, path: "/collaboration/device-observations", input: M{"event": "clicked", "locator": locator}}, 204)
}

func (j deviceJourney) nextDevice(ref string) string {
	j.t.Helper()
	var first string
	require.NoError(j.t, j.db.QueryRow(j.t.Context(), `SELECT device_id::text FROM work_delivery_queue
		WHERE notice_ref=$1 AND state='queued' AND next_at<=clock_timestamp() ORDER BY next_at,delivery_id LIMIT 1`, ref).Scan(&first))
	return first
}

func (j deviceJourney) retryAndChangeAccount() (string, string, deviceKeys) {
	t := j.t
	t.Helper()
	loginA := str(j.read(0, "/devices/consent"), "login_ref")
	loginB := str(j.read(1, "/devices/consent"), "login_ref")
	require.True(t, isID(loginA) && isID(loginB) && loginA != loginB)
	consume := j.prepareOffline(loginA)
	a, b := newDeviceKeys(t), newDeviceKeys(t)
	da := str(j.subscribe(0, a), "device_id")
	db := str(j.subscribe(1, b), "device_id")
	o := j.invite(2)
	j.receiver.status.Store(0)
	for i := range 2 {
		first := j.nextDevice(o.ref)
		w := j.worker(j.receiver, i)
		require.True(t, first == da || first == db)
		if first == db {
			w.courier.dial = func(context.Context, string, string) (net.Conn, error) { return nil, context.DeadlineExceeded }
		}
		j.step(w, true)
	}
	require.EqualValues(t, 2, j.receiver.calls.Load())
	stale := j.readPush(j.receiver, a)
	require.Equal(t, 1, j.count(`SELECT count(*) FROM work_delivery_queue WHERE device_id=$1 AND notice_ref=$2 AND state='unknown'
		AND attempts=1 AND released_at IS NOT NULL AND accepted_at IS NULL AND delivered_at IS NULL AND clicked_at IS NULL`, da, o.ref))
	require.Equal(t, 1, j.count(`SELECT count(*) FROM work_delivery_queue WHERE device_id=$1 AND notice_ref=$2 AND state='queued'
		AND attempts=1 AND released_at IS NULL AND next_at=last_attempt_at+interval '1 minute'`, db, o.ref))
	require.NoError(t, j.repeatNotice(o.ref))
	j.step(j.worker(j.receiver, 1), false)
	j.tokens[0] = ""
	require.Equal(t, 2, j.count("SELECT count(*) FROM web_login_instances WHERE user_id=$1 AND state='active'", j.accounts[0]))
	replacement := j.call(deviceRequest{actor: -1, replica: 1, path: "/auth/register", input: M{
		"email": id() + "@example.invalid", "password": id(), "display_name": "Synthetic",
	}}, 201)
	j.tokens[0] = str(replacement, "jwt")
	require.NotEmpty(t, j.tokens[0])
	newLogin := str(j.read(0, "/devices/consent"), "login_ref")
	require.True(t, isID(newLogin) && newLogin != loginA && newLogin != loginB)
	for _, path := range []string{"/devices", "/desk/notices", "/collaboration/notices"} {
		require.Zero(t, len(list(j.read(0, path), "items")))
	}
	j.observe(0, stale)
	consume("confirmed")
	consume("unconfirmed")
	require.Equal(t, 1, j.count("SELECT count(*) FROM web_login_instances WHERE login_ref=$1 AND state='revoked'", loginA))
	require.Equal(t, 2, j.count("SELECT count(*) FROM web_login_instances WHERE login_ref IN ($1,$2) AND state='active'", loginB, newLogin))
	require.Equal(t, 1, j.count("SELECT count(*) FROM work_device_subscriptions WHERE device_id=$1 AND state='disabled' AND credentials IS NULL AND endpoint_digest IS NULL", da))
	require.Equal(t, 1, j.count("SELECT count(*) FROM work_device_subscriptions WHERE device_id=$1 AND state='active' AND login_ref=$2", db, loginB))
	newDevice := str(j.subscribe(0, a), "device_id")
	require.True(t, newDevice != da && newDevice != db)
	j.observe(0, stale)
	j.observe(1, stale)
	require.Zero(t, j.count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1 AND clicked_at IS NOT NULL", o.ref))
	j.tokens[1] = str(j.call(deviceRequest{actor: 1, path: "/auth/refresh", input: M{}}, 200), "jwt")
	require.True(t, loginB == str(j.read(1, "/devices/consent"), "login_ref"))
	require.NoError(t, j.repeatNotice(o.ref))
	j.step(j.worker(j.receiver, 1), false)
	require.EqualValues(t, 2, j.receiver.calls.Load())
	t.Log("phase=offline_consumed retained=1 old_revoked=1 late_clicks=0 early_retries=0")
	j.receiver.status.Store(201)
	var micros int64
	require.NoError(t, j.db.QueryRow(t.Context(), `SELECT ceil(extract(epoch FROM next_at-clock_timestamp())*1000000)::bigint
		FROM work_delivery_queue WHERE notice_ref=$1 AND device_id=$2 AND state='queued'`, o.ref, db).Scan(&micros))
	require.Positive(t, micros)
	require.LessOrEqual(t, micros, time.Minute.Microseconds())
	select {
	case <-t.Context().Done():
		t.Fatal("retry interrupted")
	case <-time.After(time.Duration(micros)*time.Microsecond + 25*time.Millisecond):
	}
	j.step(j.worker(j.receiver, 1), true)
	locator := j.readPush(j.receiver, b)
	require.Equal(t, 1, j.count(`SELECT count(*) FROM work_delivery_queue WHERE device_id=$1 AND notice_ref=$2 AND state='accepted'
		AND attempts=2 AND accepted_at IS NOT NULL AND released_at>=next_at AND delivered_at IS NULL AND clicked_at IS NULL AND action_completed_at IS NULL`, db, o.ref))
	j.step(j.worker(j.receiver, 0), false)
	require.EqualValues(t, 3, j.receiver.calls.Load())
	j.observe(0, locator)
	require.Zero(t, j.count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1 AND clicked_at IS NOT NULL", o.ref))
	j.observe(1, locator)
	j.observe(1, locator)
	require.Equal(t, 1, j.count("SELECT count(*) FROM work_delivery_queue WHERE device_id=$1 AND notice_ref=$2 AND clicked_at IS NOT NULL AND delivered_at IS NULL", db, o.ref))
	j.readAndAccept(o, 2)
	require.Equal(t, 1, j.count("SELECT count(*) FROM work_delivery_queue WHERE device_id=$1 AND notice_ref=$2 AND state='unknown' AND attempts=1 AND clicked_at IS NULL AND accepted_at IS NULL", da, o.ref))
	require.Equal(t, 2, j.count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1", o.ref))
	t.Log("phase=retry_after_60s unknown=1 accepted=1 clicked=1 delivered=0 read=1 action=1")
	return newDevice, db, b
}

func TestNextDeviceJourneyHTTP(t *testing.T) {
	j := deviceJourney{newDeviceProbe(t), newSyntheticPushServer(t)}
	j.quietAndInvalid()
	a, b, key := j.retryAndChangeAccount()
	services := j.cfg.WorkPushServices
	mode := func() string {
		return str(obj(obj(j.read(1, "/capabilities?schema=2"), "features"), "push"), "mode")
	}
	require.Equal(t, "on", mode())
	j.cfg.WorkPushServices = ""
	require.Equal(t, "finishing", mode())
	j.call(deviceRequest{actor: 1, path: "/devices/consent"}, 403)
	j.readAndAccept(j.invite(0), 0)
	outage := j.invite(0)
	j.step(j.worker(j.receiver, 0), false)
	require.EqualValues(t, 3, j.receiver.calls.Load())
	t.Log("phase=outage inbox_completed=1 unread=1 new_attempts=0")
	j.cfg.WorkPushServices = services
	require.Equal(t, "on", mode())
	require.NotEmpty(t, str(j.read(1, "/devices/consent"), "consent_ref"))
	for _, h := range j.handlers {
		require.NoError(t, h.Tick(t.Context()))
	}
	require.Nil(t, j.read(1, "/collaboration/notices/"+outage.legacy)["read_at"])
	require.Zero(t, j.count("SELECT count(*) FROM work_device_intents WHERE notice_ref=$1", outage.ref))
	require.Zero(t, j.count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1", outage.ref))
	j.step(j.worker(j.receiver, 0), false)
	j.readAndAccept(outage, 0)
	require.EqualValues(t, 3, j.receiver.calls.Load())
	fresh := j.invite(1)
	j.step(j.worker(j.receiver, 0), true)
	j.readPush(j.receiver, key)
	require.Equal(t, 1, j.count("SELECT count(*) FROM work_delivery_queue WHERE device_id=$1 AND notice_ref=$2 AND state='accepted' AND attempts=1", b, fresh.ref))
	j.readAndAccept(fresh, 1)
	j.finish(a, b, 4)
	t.Log("phase=recovered backfill=0 new_accepted=1 local_tls_requests=4 pending=0 active_devices=0 active_logins=0")
}

func (j deviceJourney) finish(a, b string, calls int) {
	t := j.t
	t.Helper()
	j.disable(0, a)
	j.disable(1, b)
	for actor := range 3 {
		j.call(deviceRequest{actor: actor, path: "/auth/logout", input: M{}}, 204)
	}
	var current string
	require.NoError(t, j.db.QueryRow(t.Context(), "SELECT user_id::text FROM work_device_subscriptions WHERE device_id=$1", a).Scan(&current))
	users := []string{j.accounts[0], j.accounts[1], current}
	require.Zero(t, j.count(`SELECT count(*) FROM work_device_subscriptions WHERE user_id=ANY($1::uuid[])
		AND (state='active' OR credentials IS NOT NULL OR endpoint_digest IS NOT NULL)`, users))
	require.Zero(t, j.count("SELECT count(*) FROM web_login_instances WHERE state='active' AND user_id=ANY($1::uuid[])", users))
	require.Zero(t, j.count(`SELECT count(*) FROM work_delivery_queue q JOIN work_device_subscriptions d USING(device_id)
		WHERE d.user_id=ANY($1::uuid[]) AND (q.state IN ('queued','leased','sending') OR q.lease_until IS NOT NULL)`, users))
	require.EqualValues(t, calls, j.receiver.calls.Load())
	require.Zero(t, j.receiver.redirect.Load())
	require.Zero(t, len(j.receiver.requests))
}

func (j deviceJourney) action(actor int, lane, kind string) M {
	j.t.Helper()
	page := j.read(actor, "/desk?lane="+lane)
	require.Equal(j.t, true, page["complete"])
	for _, row := range deskTestRows(page) {
		if row["kind"] == kind && row["lane"] == lane {
			return j.read(actor, "/desk/actions/"+str(row, "action_ref"))
		}
	}
	j.t.Fatal("expected desk action missing")
	return nil
}

func (j deviceJourney) remind() {
	t := j.t
	t.Helper()
	wait := j.action(2, "waiting", "wait_answer")
	require.Contains(t, list(wait, "allowed_actions"), "desk.remind")
	target := M{"action_ref": wait["action_ref"]}
	input := M{"recipient_ref": wait["recipient_ref"]}
	revision := str(wait, "revision")
	ticket := j.ticket(2, "desk.remind", target, input, revision, 201)
	for replica := range 2 {
		r := j.call(deviceRequest{actor: 2, replica: replica, path: "/desk/actions/" + str(wait, "action_ref") + "/remind",
			input: input, key: str(ticket, "key"), condition: revision}, 200)
		require.Equal(t, "committed", r["state"])
		require.Equal(t, true, obj(r, "result")["recorded"])
	}
}

func TestNextDeviceJourneyOrderHTTP(t *testing.T) {
	for _, first := range []string{"manual", "auto"} {
		t.Run(first, func(t *testing.T) {
			j := deviceJourney{newDeviceProbe(t), newSyntheticPushServer(t)}
			ctx := t.Context()
			item, owner, offer := j.verifiedOffer(1, 2, "L")
			lead := j.accept(2, offer, "L")
			require.NoError(t, j.handlers[0].Tick(ctx))
			manual := first == "manual"
			keys := [2]deviceKeys{newDeviceKeys(t), newDeviceKeys(t)}
			var devices [2]string
			if manual {
				devices[0] = j.subscribeQuiet(0)
			} else {
				devices[0] = str(j.subscribe(0, keys[0]), "device_id")
			}
			devices[1] = str(j.subscribe(1, keys[1]), "device_id")
			path := "/items/" + item
			version := str(j.read(2, "/collaboration"+path), "revision")
			q := j.commit(2, "blocker.open", path+"/blockers", M{"item_id": item}, version, M{
				"lead_term": lead, "kind": "material", "mode": "ask_owner", "text": "核对材料",
			}, 201)
			action := str(j.action(1, "mine", "answer"), "action_ref")
			if manual {
				j.remind()
			} else {
				require.NoError(t, j.handlers[1].Tick(ctx))
			}
			var ref string
			require.NoError(t, j.db.QueryRow(ctx, `SELECT notice_ref::text FROM work_next_notices
				WHERE user_id=$1 AND action_ref=$2 AND stage=0 AND (legacy_id IS NULL)=$3`, j.accounts[0], action, manual).Scan(&ref))
			require.Equal(t, 2, j.state(ref, "queued"))
			if manual {
				for i := range 2 {
					j.step(j.worker(j.receiver, i), true)
				}
				j.readPush(j.receiver, keys[1])
				require.Equal(t, 1, j.state(ref, "suppressed"))
				j.disable(0, devices[0])
				devices[0] = str(j.subscribe(0, keys[0]), "device_id")
				require.NoError(t, j.handlers[1].Tick(ctx))
			} else {
				chosen := j.nextDevice(ref)
				actor := 0
				if chosen == devices[1] {
					actor = 1
				}
				require.True(t, chosen == devices[actor])
				j.step(j.worker(j.receiver, 0), true)
				j.readPush(j.receiver, keys[actor])
				j.disable(actor, chosen)
				devices[actor] = j.subscribeQuiet(actor)
				j.remind()
			}
			require.NoError(t, j.handlers[0].Tick(ctx))
			require.Equal(t, 1, j.count("SELECT count(*) FROM work_next_reminders WHERE requester_id=$1 AND action_ref=$2", j.accounts[1], action))
			require.Equal(t, 1, j.count("SELECT count(*) FROM work_next_notices WHERE user_id=$1 AND action_ref=$2", j.accounts[0], action))
			require.Equal(t, 1, j.count("SELECT count(*) FROM work_device_intents WHERE user_id=$1 AND action_ref=$2 AND stage=0", j.accounts[0], action))
			require.Equal(t, 2, j.count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1", ref))
			require.Equal(t, 1, j.count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1 AND device_id IN ($2,$3)", ref, devices[0], devices[1]))
			require.Equal(t, 1, j.state(ref, "accepted"))
			w := j.worker(j.receiver, 1)
			var lease *deviceLease
			if manual {
				ticket := j.ticket(1, "desk.read", M{"notice_ref": ref}, M{}, "N1", 201)
				r := j.call(deviceRequest{actor: 1, replica: 1, path: "/desk/notices/" + ref + "/read", key: str(ticket, "key"), condition: "N1", input: M{}}, 200)
				require.Equal(t, true, obj(r, "result")["recorded"])
				require.Equal(t, 1, j.count("SELECT count(*) FROM work_next_notices WHERE notice_ref=$1 AND read_at IS NOT NULL AND revision=2", ref))
			} else {
				var err error
				lease, err = w.claim(ctx)
				require.NoError(t, err)
				require.True(t, lease != nil && lease.notice == ref)
				allowed, err := w.authorize(ctx, lease, false)
				require.NoError(t, err)
				require.True(t, allowed)
			}
			require.Zero(t, j.count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1 AND action_completed_at IS NOT NULL", ref))
			target := M{"item_id": item, "blocker_id": q["blocker_id"]}
			j.commit(1, "blocker.answer", path+"/blockers/"+str(q, "blocker_id")+"/answer", target, str(q, "revision"), M{
				"owner_term": owner, "lead_term": lead, "blocker_version": q["version"], "text": "已核对",
			}, 200)
			if !manual {
				allowed, err := w.authorize(ctx, lease, true)
				require.NoError(t, err)
				require.False(t, allowed)
			}
			require.NoError(t, j.repeatNotice(ref))
			j.step(w, false)
			require.Equal(t, 1, j.count(`SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1
				AND state='suppressed' AND released_at IS NULL AND attempts=0 AND lease_until IS NULL`, ref))
			require.Equal(t, 2, j.count(`SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1
				AND action_completed_at IS NOT NULL AND delivered_at IS NULL AND clicked_at IS NULL`, ref))
			j.finish(devices[0], devices[1], 1)
			t.Logf("phase=%s_first notices=1 reminder=1 accepted=1 suppressed=1 backfill=0 completed=2 pending=0", first)
		})
	}
}
