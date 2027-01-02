package collaboration

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

type inboxFixture struct {
	t    *testing.T
	c    *command
	user string
}

func inboxTestDatabase(t *testing.T) {
	t.Helper()
	if dsn := os.Getenv("INBOX_TEST_DATABASE_URL"); dsn != "" {
		t.Setenv("COLLABORATION_TEST_DATABASE_URL", dsn)
	}
}

func newInboxFixture(t *testing.T) *inboxFixture {
	t.Helper()
	inboxTestDatabase(t)
	p := workTestPool(t)
	ctx := t.Context()
	tx, err := p.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	u := uuid.NewString()
	req := httptest.NewRequest("GET", "/actions", nil)
	req.Header.Set("Authorization", "Bearer "+uuid.NewString())
	httpCtx := echo.New().NewContext(req, httptest.NewRecorder())
	c := &command{tx: tx, pool: p, ctx: ctx, http: httpCtx, cfg: &config.Config{JWTSecret: uuid.NewString()}, actor: u, epoch: 1,
		mode: "on", notices: true, query: url.Values{}, target: M{}, input: M{}}
	f := &inboxFixture{t: t, c: c, user: u}
	f.exec("INSERT INTO users(id,email,display_name,password_hash) VALUES ($1,$2,'Inbox','synthetic')", u, u+"@example.invalid")
	f.exec("UPDATE work_mode SET mode='on',notices_enabled=true WHERE singleton")
	require.NoError(t, tx.QueryRow(ctx, "SELECT clock_timestamp(),incarnation,mode_epoch,invite_epoch FROM work_mode WHERE singleton").Scan(&c.now, &c.incarnation, &c.modeEpoch, &c.inviteEpoch))
	require.NoError(t, inboxMode(c))
	return f
}

func (f *inboxFixture) exec(sql string, args ...any) {
	f.t.Helper()
	_, err := f.c.tx.Exec(f.c.ctx, sql, args...)
	require.NoError(f.t, err)
}

func (f *inboxFixture) count(sql string, args ...any) int {
	f.t.Helper()
	var n int
	require.NoError(f.t, f.c.tx.QueryRow(f.c.ctx, sql, args...).Scan(&n))
	return n
}

func (f *inboxFixture) newOpen(code string, due any) string {
	f.t.Helper()
	item := uuid.NewString()
	f.exec(`INSERT INTO work_items(id,item_code,owner_id,brief,brief_ref,state,mode,policy,reviewer_count,updated_at,published_at,due_at)
        VALUES($1,$2,$3,'{"title":"synthetic-private-title"}',$2,'open','request','independent',1,$4,$4,$5)`, item, code, f.user, f.c.now, due)
	f.exec("INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq) VALUES($1,'O',$2,1,$3,$4,1)", item, f.user, uuid.NewString(), uuid.NewString())
	require.NoError(f.t, inboxProject(f.c, item, "item.publish"))
	return item
}

func (f *inboxFixture) claim(limit int) []inboxJob {
	f.t.Helper()
	jobs, err := inboxClaim(f.c.ctx, f.c.tx, f.c.now, limit, f.user, inboxRestrictions{})
	require.NoError(f.t, err)
	return jobs
}

func (f *inboxFixture) deliver() {
	f.t.Helper()
	for _, job := range f.claim(100) {
		require.NoError(f.t, inboxConsume(f.c, job))
	}
}

func (f *inboxFixture) read(fn func(*command) (M, error)) M {
	f.t.Helper()
	result, err := fn(f.c)
	require.NoError(f.t, err)
	buf, err := json.Marshal(result)
	require.NoError(f.t, err)
	require.NotContains(f.t, string(buf), "synthetic-private-title")
	var got M
	require.NoError(f.t, json.Unmarshal(buf, &got))
	return got
}

func (f *inboxFixture) pref(subject string, version int, input M) M {
	f.t.Helper()
	f.c.kind, f.c.target, f.c.condition, f.c.input = "preference.set", M{"subject": subject}, fmt.Sprint("P", version), input
	got, err := inboxSetPreference(f.c)
	require.NoError(f.t, err)
	require.Equal(f.t, "saved", got["outcome"])
	return got
}

func inboxTestAction(t *testing.T, result M, slot string) M {
	t.Helper()
	for _, g := range result["items"].([]any) {
		for _, v := range g.(M)["actions"].([]any) {
			if v.(M)["slot"] == slot {
				return v.(M)
			}
		}
	}
	t.Fatalf("missing action for %s", slot)
	return nil
}

func TestInboxPostgresVacancySnoozeAndReopen(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	i := f.newOpen(uuid.NewString(), c.now.Add(72*time.Hour))
	first := f.read(inboxActions)
	require.Equal(t, 1.0, first["visible_groups"])
	require.Equal(t, 2.0, first["visible_actions"])
	a := inboxTestAction(t, first, "R1")["action_id"].(string)
	b := inboxTestAction(t, first, "L")["action_id"].(string)
	f.deliver()
	require.Equal(t, 2.0, f.read(inboxNotices)["notice_unread"])
	for index, act := range []string{a, b} {
		res := f.pref(act, 0, M{"type": "snooze", "value": c.now.Add(time.Hour).UTC().Format(time.RFC3339Nano), "action_ref": act})
		require.EqualValues(t, 1, res["preference_version"])
		current := f.read(inboxActions)
		require.Equal(t, 1.0, current["unresolved_groups"])
		require.Equal(t, float64(1-index), current["visible_actions"])
		require.Equal(t, 1.0, current["snoozed_groups"])
		require.Equal(t, float64(index+1), current["snoozed_actions"])
		require.Equal(t, 2.0, f.read(inboxNotices)["notice_unread"])
	}
	_, err := inboxSetPreference(c)
	require.Error(t, err)
	f.pref(b, 1, M{"type": "snooze", "value": nil, "action_ref": b})
	require.Equal(t, b, inboxTestAction(t, f.read(inboxActions), "L")["action_id"])
	require.NoError(t, inboxProject(c, i, "normalized"))
	require.Equal(t, b, inboxTestAction(t, f.read(inboxActions), "L")["action_id"])
	c.mode = "drain"
	f.exec("UPDATE work_mode SET mode='drain',mode_epoch=mode_epoch+1,invite_epoch=invite_epoch+1 WHERE singleton")
	c.modeEpoch++
	c.inviteEpoch++
	require.NoError(t, inboxMode(c))
	require.Zero(t, f.read(inboxActions)["unresolved_groups"])
	require.Zero(t, f.read(inboxNotices)["notice_unread"])
	c.mode = "on"
	f.exec("UPDATE work_mode SET mode='on',mode_epoch=mode_epoch+1 WHERE singleton")
	c.modeEpoch++
	require.NoError(t, inboxMode(c))
	reopened := f.read(inboxActions)
	require.Equal(t, 2.0, reopened["visible_actions"])
	next := inboxTestAction(t, reopened, "R1")["action_id"]
	require.NotEqual(t, a, next)
	require.NoError(t, inboxMode(c))
	require.Equal(t, next, inboxTestAction(t, f.read(inboxActions), "R1")["action_id"])
	f.deliver()
	require.Equal(t, 2.0, f.read(inboxNotices)["notice_unread"])
	require.Zero(t, f.count("SELECT count(*) FROM notifications WHERE user_id=$1", f.user))
	require.Equal(t, 1, f.count("SELECT revision FROM work_items WHERE id=$1", i))
}

func TestInboxPostgresLeaseFencingAndAtomicDelivery(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	c.now = c.now.Add(-time.Minute)
	f.exec("UPDATE work_inbox_state SET enabled_from=$1 WHERE singleton", c.now)
	i := f.newOpen(uuid.NewString(), c.now.Add(48*time.Hour))
	jobs := f.claim(50)
	require.Len(t, jobs, 2)
	require.Empty(t, f.claim(50))
	c.now = c.now.Add(60*time.Second - time.Microsecond)
	require.Empty(t, f.claim(50))
	c.now = c.now.Add(time.Microsecond)
	reissued := f.claim(50)
	require.Len(t, reissued, 2)
	require.NoError(t, inboxConsume(c, jobs[0]))
	require.Zero(t, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1", f.user))
	f.exec("SAVEPOINT before_delivery")
	require.NoError(t, inboxConsume(c, reissued[0]))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1", f.user))
	f.exec("ROLLBACK TO SAVEPOINT before_delivery")
	require.Zero(t, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1", f.user))
	require.NoError(t, inboxConsume(c, reissued[0]))
	require.NoError(t, inboxConsume(c, reissued[0]))
	require.NoError(t, inboxConsume(c, reissued[1]))
	require.Equal(t, 2, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1", f.user))
	require.Equal(t, 2, f.count("SELECT max(seq) FROM work_notices WHERE user_id=$1", f.user))
	got := f.read(inboxNotices)
	n := got["items"].([]any)[0].(M)
	require.Len(t, n, 5)
	require.Nil(t, n["read_at"])
	require.Equal(t, "ordinary", n["kind"])
	c.target = M{"notice_id": n["notice_id"]}
	c.condition = "N1"
	c.input = M{}
	require.Equal(t, M{"item_id": i, "type": "item"}, f.read(inboxTarget))
	require.Equal(t, "processed", f.read(inboxRead)["outcome"])
	require.NoError(t, inboxConsume(c, reissued[0]))
	require.Equal(t, 1.0, f.read(inboxNotices)["notice_unread"])
	c.actor = uuid.NewString()
	_, err := inboxTarget(c)
	require.Error(t, err)
	_, err = inboxRead(c)
	require.Error(t, err)
	c.actor = f.user
	c.epoch++
	_, err = inboxTarget(c)
	require.Error(t, err)
	c.epoch--
	f.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.user)
	_, err = inboxTarget(c)
	require.Error(t, err)
	require.Zero(t, f.count("SELECT count(*) FROM notifications WHERE user_id=$1", f.user))
}

func TestInboxPostgresSubscriptionBoundaries(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	f.newOpen(uuid.NewString(), c.now.Add(48*time.Hour))
	early := f.claim(10)
	require.Len(t, early, 2)
	require.NoError(t, inboxConsume(c, early[0]))
	f.pref("subscribe", 0, M{"type": "subscribe", "value": false})
	f.newOpen(uuid.NewString(), nil)
	f.pref("subscribe", 1, M{"type": "subscribe", "value": true})
	require.NoError(t, inboxConsume(c, early[1]))
	f.deliver()
	require.Equal(t, 1.0, f.read(inboxNotices)["notice_unread"])
	c.now = c.now.Add(24 * time.Hour)
	f.deliver()
	require.Equal(t, 3.0, f.read(inboxNotices)["notice_unread"])
	require.Equal(t, 2, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1 AND kind='due_24h'", f.user))
	c.notices = false
	f.exec("UPDATE work_mode SET notices_enabled=false WHERE singleton")
	require.NoError(t, inboxMode(c))
	f.newOpen(uuid.NewString(), nil)
	require.Equal(t, 6.0, f.read(inboxActions)["visible_actions"])
	c.notices = true
	f.exec("UPDATE work_mode SET notices_enabled=true WHERE singleton")
	require.NoError(t, inboxMode(c))
	c.now = c.now.Add(24 * time.Hour)
	f.deliver()
	require.Equal(t, 5.0, f.read(inboxNotices)["notice_unread"])
	require.Equal(t, 2, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1 AND kind='overdue'", f.user))
	f.deliver()
	require.Equal(t, 5.0, f.read(inboxNotices)["notice_unread"])
}

func TestInboxPostgresSnapshotWatermark(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	f.newOpen(uuid.NewString(), nil)
	f.newOpen(uuid.NewString(), nil)
	f.deliver()
	c.query = url.Values{"limit": {"2"}, "view": {"unread"}}
	first := f.read(inboxNotices)
	require.Len(t, first["items"], 2)
	require.Equal(t, 4.0, first["notice_unread"])
	f.newOpen(uuid.NewString(), nil)
	f.deliver()
	c.query.Set("cursor", first["next_cursor"].(string))
	next := f.read(inboxNotices)
	require.Len(t, next["items"], 2)
	require.Equal(t, first["snapshot_ref"], next["snapshot_ref"])
	require.NotEqual(t, first["page_ref"], next["page_ref"])
	require.Nil(t, next["next_cursor"])
	require.Equal(t, true, next["refresh_available"])
	c.query.Set("view", "all")
	_, err := inboxNotices(c)
	require.Error(t, err)
	c.query = url.Values{}
	c.kind, c.condition = "notice.range", fmt.Sprintf("N%.0f", first["snapshot_version"])
	c.input = M{"scope": "page", "snapshot_ref": first["snapshot_ref"], "page_ref": uuid.NewString()}
	_, err = inboxRange(c)
	require.Error(t, err)
	c.input["page_ref"] = first["page_ref"]
	require.Equal(t, M{"outcome": "processed"}, f.read(inboxRange))
	require.Equal(t, 4.0, f.read(inboxNotices)["notice_unread"])
	require.Equal(t, M{"outcome": "processed"}, f.read(inboxRange))
	require.Equal(t, 4.0, f.read(inboxNotices)["notice_unread"])
	c.input = M{"scope": "filtered", "snapshot_ref": first["snapshot_ref"], "page_ref": nil}
	require.Equal(t, M{"outcome": "processed"}, f.read(inboxRange))
	require.Equal(t, 2.0, f.read(inboxNotices)["notice_unread"])
	c.http.Request().Header.Set("Authorization", "Bearer "+uuid.NewString())
	_, err = inboxRange(c)
	require.Error(t, err)
}

func TestInboxPostgresSnapshotExpiryEvictionAndAuthorization(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	for n := 0; n < 21; n++ {
		f.newOpen(fmt.Sprintf("inbox-%02d-%s", n, uuid.NewString()), nil)
	}
	c.query = url.Values{"limit": {"20"}}
	first := f.read(inboxActions)
	require.Len(t, first["items"], 20)
	cursor := first["next_cursor"].(string)
	c.query.Set("cursor", cursor)
	next := f.read(inboxActions)
	require.Len(t, next["items"], 1)
	finalID := next["items"].([]any)[0].(M)["item_id"]
	f.exec("UPDATE work_items SET state='canceled',closed_at=clock_timestamp(),closure='canceled' WHERE id=$1", finalID)
	require.NoError(t, inboxProject(c, finalID.(string), "item.cancel"))
	require.Empty(t, f.read(inboxActions)["items"])
	c.query.Del("cursor")
	for i := 0; i < 10; i++ {
		f.read(inboxActions)
	}
	c.query.Set("cursor", cursor)
	_, err := inboxActions(c)
	require.Error(t, err)
	c.query = url.Values{"limit": {"1"}}
	latest := f.read(inboxActions)
	c.query.Set("cursor", latest["next_cursor"].(string))
	c.now = c.now.Add(5 * time.Minute)
	_, err = inboxActions(c)
	require.Error(t, err)
}

func TestInboxPostgresArchiveGuardAndIsolation(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	i := f.newOpen(uuid.NewString(), nil)
	c.target = M{"subject": i}
	c.condition = "P0"
	c.input = M{"type": "archive", "value": true, "item_id": i}
	_, err := inboxSetPreference(c)
	require.Error(t, err)
	f.exec("UPDATE work_items SET state='canceled',closed_at=clock_timestamp(),closure='canceled',body_until=clock_timestamp()+interval '90 days',hold_until=clock_timestamp()+interval '365 days' WHERE id=$1", i)
	require.NoError(t, inboxProject(c, i, "item.cancel"))
	f.pref(i, 0, c.input)
	archived, err := c.archived(i)
	require.NoError(t, err)
	require.True(t, archived)
	c.actor = uuid.NewString()
	archived, err = c.archived(i)
	require.NoError(t, err)
	require.False(t, archived)
	_, err = inboxGetPreference(c)
	require.Error(t, err)
	c.actor = f.user
	f.pref(i, 1, M{"type": "archive", "value": false, "item_id": i})
	archived, err = c.archived(i)
	require.NoError(t, err)
	require.False(t, archived)
}

func TestInboxPostgresConstraintsAndRollback(t *testing.T) {
	f := newInboxFixture(t)
	f.exec("SAVEPOINT inbox_start")
	f.newOpen(uuid.NewString(), nil)
	f.deliver()
	require.Equal(t, 2, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1", f.user))
	for _, q := range []string{
		"UPDATE work_notices SET seq=0 WHERE user_id=$1",
		"UPDATE work_notices SET kind='agent_run_waiting' WHERE user_id=$1",
		"UPDATE work_notices SET seq=1 WHERE user_id=$1",
		"UPDATE work_notices SET epoch=epoch+1 WHERE user_id=$1",
	} {
		nested, err := f.c.tx.Begin(f.c.ctx)
		require.NoError(t, err)
		_, err = nested.Exec(f.c.ctx, q, f.user)
		require.Error(t, err)
		require.NoError(t, nested.Rollback(f.c.ctx))
	}
	f.exec("ROLLBACK TO SAVEPOINT inbox_start")
	require.Zero(t, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1", f.user))
	require.Zero(t, f.count("SELECT count(*) FROM work_outbox WHERE user_id=$1", f.user))
	require.Zero(t, f.count("SELECT count(*) FROM work_inbox_entries WHERE user_id=$1", f.user))
}

func TestInboxPostgresOfferLifecycleAndPrivateCandidate(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	i := f.newOpen(uuid.NewString(), c.now.Add(-time.Hour))
	initial := f.read(inboxActions)
	a := inboxTestAction(t, initial, "R1")["action_id"]
	b := inboxTestAction(t, initial, "L")["action_id"]
	candidate := uuid.NewString()
	f.exec("INSERT INTO users(id,email,display_name,password_hash) VALUES($1,$2,'Candidate','synthetic')", candidate, candidate+"@example.invalid")
	for _, reason := range []string{"declined", "revoked", "expired", "role_conflict", "account_lost"} {
		offer := uuid.NewString()
		f.exec(`INSERT INTO work_offers(id,item_id,slot,owner_term,stage,applicant_id,applicant_epoch,invite_epoch,check_code,reason,created_at,expires_at)
         SELECT $1,$2,'R1',id,'applied',$3,1,$4,'test','vacancy',$5,$6 FROM work_terms WHERE item_id=$2 AND slot='O'`, offer, i, candidate, c.inviteEpoch, c.now, c.now.Add(72*time.Hour))
		require.NoError(t, inboxProject(c, i, "offer.apply"))
		require.Equal(t, "verify_offer", inboxTestAction(t, f.read(inboxActions), "R1")["kind"])
		c.actor = candidate
		require.Empty(t, f.read(inboxActions)["items"])
		c.actor = f.user
		f.exec("UPDATE work_offers SET stage='verified',version=version+1,check_code=NULL WHERE id=$1", offer)
		require.NoError(t, inboxProject(c, i, "offer.verify"))
		c.actor = candidate
		got := f.read(inboxActions)
		candidateGroup := got["items"].([]any)[0].(M)
		require.Nil(t, candidateGroup["item_code"])
		require.Nil(t, candidateGroup["item_id"])
		require.Equal(t, offer, candidateGroup["offer_id"])
		act := inboxTestAction(t, got, "R1")
		require.Equal(t, "accept_offer", act["kind"])
		require.NotNil(t, act["hard_until"])
		require.Equal(t, M{"type": "offer", "offer_id": offer}, act["subject_ref"])
		c.actor = f.user
		f.exec("UPDATE work_offers SET stage=$2,closed_at=$3 WHERE id=$1", offer, reason, c.now)
		require.NoError(t, inboxProject(c, i, "normalized"))
		after := f.read(inboxActions)
		reactivated := inboxTestAction(t, after, "R1")["action_id"]
		require.NotEqual(t, a, reactivated)
		require.Equal(t, b, inboxTestAction(t, after, "L")["action_id"])
		require.NoError(t, inboxProject(c, i, "normalized"))
		require.Equal(t, reactivated, inboxTestAction(t, f.read(inboxActions), "R1")["action_id"])
		a = reactivated
	}
	require.Equal(t, 6, f.count("SELECT attention_generation FROM work_inbox_seats WHERE item_id=$1 AND slot='R1'", i))
	require.Equal(t, 1, f.count("SELECT vacancy_generation FROM work_inbox_seats WHERE item_id=$1 AND slot='R1'", i))
	f.deliver()
	require.Equal(t, 2, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1 AND kind='overdue'", f.user))
	require.Zero(t, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1", candidate))
}

func TestInboxPostgresSnoozedPendingAndLateHighest(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	f.newOpen(uuid.NewString(), c.now.Add(26*time.Hour))
	a := inboxTestAction(t, f.read(inboxActions), "L")["action_id"].(string)
	f.pref(a, 0, M{"type": "snooze", "value": c.now.Add(5 * time.Hour).UTC().Format(time.RFC3339Nano), "action_ref": a})
	f.deliver()
	require.Equal(t, 1.0, f.read(inboxNotices)["notice_unread"])
	c.now = c.now.Add(2 * time.Hour)
	f.deliver()
	require.Equal(t, 3.0, f.read(inboxNotices)["notice_unread"])
	require.Equal(t, 2.0, f.read(inboxActions)["visible_actions"])
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1 AND kind='ordinary'", f.user))
	f.newOpen(uuid.NewString(), c.now.Add(50*time.Hour))
	c.now = c.now.Add(51 * time.Hour)
	f.deliver()
	require.Equal(t, 7.0, f.read(inboxNotices)["notice_unread"])
	require.Equal(t, 4, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1 AND kind='overdue'", f.user))
}

func TestInboxPostgresIndependentClocksAndChange(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	draft := uuid.NewString()
	f.exec(`INSERT INTO work_items(id,item_code,owner_id,brief,brief_ref,updated_at,draft_until)
        VALUES($1,$2,$3,'{}',$2,$4,$5)`, draft, uuid.NewString(), f.user, c.now, c.now.Add(30*24*time.Hour))
	f.exec("INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq) VALUES($1,'O',$2,1,$3,$4,1)", draft, f.user, uuid.NewString(), uuid.NewString())
	require.NoError(t, inboxProject(c, draft, "item.create"))
	start := c.now
	c.now = start.Add(23*24*time.Hour - time.Microsecond)
	f.deliver()
	require.Zero(t, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1", f.user))
	c.now = c.now.Add(time.Microsecond)
	f.deliver()
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1 AND kind='draft_expiring'", f.user))
	f.exec("UPDATE work_items SET updated_at=$2,draft_until=$3,revision=revision+1 WHERE id=$1", draft, c.now, c.now.Add(30*24*time.Hour))
	require.NoError(t, inboxProject(c, draft, "item.edit"))
	require.Zero(t, f.read(inboxNotices)["notice_unread"])
	c.now = c.now.Add(30 * 24 * time.Hour)
	f.deliver()
	require.Zero(t, f.read(inboxNotices)["notice_unread"])
	i := f.newOpen(uuid.NewString(), nil)
	f.deliver()
	c.now = c.now.Add(181 * 24 * time.Hour)
	require.NoError(t, inboxProject(c, i, "normalized"))
	f.deliver()
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1 AND kind='inactive'", f.user))
	c.now = c.now.Add(30 * 24 * time.Hour)
	require.NoError(t, inboxProject(c, i, "normalized"))
	f.deliver()
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1 AND kind='inactive'", f.user))
	f.exec("UPDATE work_items SET updated_at=$2,revision=revision+1 WHERE id=$1", i, c.now)
	require.NoError(t, inboxProject(c, i, "offer.issue"))
	require.Zero(t, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1 AND kind='inactive'", f.user))
}

func TestInboxPostgresCompetingWatermarks(t *testing.T) {
	inboxTestDatabase(t)
	p := workTestPool(t)
	ctx := t.Context()
	user := uuid.NewString()
	_, err := p.Exec(ctx, "INSERT INTO users(id,email,display_name,password_hash) VALUES ($1,$2,'Inbox','synthetic')", user, user+"@example.invalid")
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := p.Exec(context.Background(), "DELETE FROM work_inbox_users WHERE user_id=$1", user)
		require.NoError(t, err)
		_, err = p.Exec(context.Background(), "DELETE FROM users WHERE id=$1", user)
		require.NoError(t, err)
	})
	_, err = p.Exec(ctx, "INSERT INTO work_inbox_users(user_id,epoch) VALUES ($1,1)", user)
	require.NoError(t, err)
	for n := 0; n < 100; n++ {
		start := make(chan struct{})
		values := make(chan int64, 2)
		errs := make(chan error, 2)
		for range 2 {
			go func() {
				<-start
				var number int64
				err := pgx.BeginFunc(ctx, p, func(tx pgx.Tx) error {
					var err error
					number, err = inboxSequence(ctx, tx, user, 1)
					return err
				})
				values <- number
				errs <- err
			}()
		}
		close(start)
		require.NoError(t, <-errs)
		require.NoError(t, <-errs)
		require.ElementsMatch(t, []int64{int64(2*n + 1), int64(2*n + 2)}, []int64{<-values, <-values})
	}
	tx, err := p.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	seq, err := inboxSequence(ctx, tx, user, 1)
	require.NoError(t, err)
	require.EqualValues(t, 201, seq)
	var last int64
	require.NoError(t, p.QueryRow(ctx, "SELECT last_seq FROM work_inbox_users WHERE user_id=$1 AND epoch=1", user).Scan(&last))
	require.EqualValues(t, 200, last)
	require.NoError(t, tx.Rollback(ctx))
	require.NoError(t, p.QueryRow(ctx, "SELECT last_seq FROM work_inbox_users WHERE user_id=$1 AND epoch=1", user).Scan(&last))
	require.EqualValues(t, 200, last)
}

func TestInboxPostgresDelayedNormalizationDoesNotInventAnEvent(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	now := c.now
	c.now = now.Add(-72 * time.Hour)
	f.exec("UPDATE work_inbox_state SET enabled_from=$1 WHERE singleton", c.now)
	item := f.newOpen(uuid.NewString(), nil)
	initial := f.read(inboxActions)
	lead := inboxTestAction(t, initial, "L")["action_id"]
	reviewer := inboxTestAction(t, initial, "R1")["action_id"]
	expiry := now.Add(-24 * time.Hour)
	offer := uuid.NewString()
	f.exec(`INSERT INTO work_offers(id,item_id,slot,owner_term,stage,token_digest,invite_epoch,reason,created_at,expires_at)
        SELECT $1,$2,'R1',id,'issued',$3,$4,'vacancy',$5,$6 FROM work_terms WHERE item_id=$2 AND slot='O'`, offer, item, uuid.NewString(), c.inviteEpoch, c.now, expiry)
	require.NoError(t, inboxProject(c, item, "offer.issue"))
	f.pref("subscribe", 0, M{"type": "subscribe", "value": false})
	f.pref("subscribe", 1, M{"type": "subscribe", "value": true})
	f.exec("UPDATE work_offers SET stage='expired',closed_at=expires_at,token_digest=NULL WHERE id=$1", offer)
	require.NoError(t, inboxProject(c, item, "normalized"))
	after := f.read(inboxActions)
	current := inboxTestAction(t, after, "R1")
	since, err := time.Parse(time.RFC3339Nano, str(current, "available_since"))
	require.NoError(t, err)
	require.True(t, expiry.Equal(since), "expired at %s, available since %s", expiry, since)
	require.NotEqual(t, reviewer, current["action_id"])
	require.Equal(t, lead, inboxTestAction(t, after, "L")["action_id"])
	f.deliver()
	require.Zero(t, f.read(inboxNotices)["notice_unread"])
}

func TestInboxPostgresReplacementLosesIncumbentBeforeSweep(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	item := f.newOpen(uuid.NewString(), nil)
	original, candidate := uuid.NewString(), uuid.NewString()
	for _, u := range []string{original, candidate} {
		f.exec("INSERT INTO users(id,email,display_name,password_hash) VALUES ($1,$2,'Test user','synthetic')", u, u+"@example.invalid")
	}
	seat := uuid.NewString()
	f.exec("INSERT INTO work_terms(id,item_id,slot,user_id,epoch,term_code,person_ref,from_seq) VALUES($1,$2,'R1',$3,1,$4,$5,1)", seat, item, original, uuid.NewString(), uuid.NewString())
	offer := uuid.NewString()
	f.exec(`INSERT INTO work_offers(id,item_id,slot,owner_term,incumbent,stage,applicant_id,applicant_epoch,invite_epoch,reason,created_at,expires_at)
        SELECT $1,$2,'R1',id,$3,'verified',$4,1,$5,'replacement',$6,$7 FROM work_terms WHERE item_id=$2 AND slot='O'`, offer, item, seat, candidate, c.inviteEpoch, c.now, c.now.Add(72*time.Hour))
	require.NoError(t, inboxProject(c, item, "offer.verify"))
	c.actor = candidate
	a := inboxTestAction(t, f.read(inboxActions), "R1")
	jobs, err := inboxClaim(c.ctx, c.tx, c.now, 1, candidate, inboxRestrictions{})
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.NoError(t, inboxConsume(c, jobs[0]))
	n := f.read(inboxNotices)["items"].([]any)[0].(M)
	c.target = M{"notice_id": n["notice_id"]}
	f.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", original)
	require.NoError(t, c.resample())
	_, err = inboxTarget(c)
	require.Error(t, err)
	_, err = inboxAction(c, str(a, "action_id"), false)
	require.Error(t, err)
	require.Zero(t, f.read(inboxNotices)["notice_unread"])
	c.actor = f.user
	before := inboxTestAction(t, f.read(inboxActions), "R1")
	var lost time.Time
	require.NoError(t, c.tx.QueryRow(c.ctx, "SELECT effective_at FROM work_invalidations WHERE user_id=$1 AND epoch=1", original).Scan(&lost))
	f.exec("UPDATE work_terms SET ended_at=$2,to_seq=2,version=2 WHERE id=$1", seat, lost)
	f.exec("UPDATE work_offers SET closed_at=$2,stage='role_conflict' WHERE id=$1", offer, lost)
	require.NoError(t, inboxProject(c, item, "normalized"))
	after := inboxTestAction(t, f.read(inboxActions), "R1")
	require.Equal(t, before["action_id"], after["action_id"])
	since, err := time.Parse(time.RFC3339Nano, str(after, "available_since"))
	require.NoError(t, err)
	require.True(t, lost.Equal(since))
}

func TestInboxPostgresDisabledPlatformRetiresDueTasks(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	c.notices = false
	f.exec("UPDATE work_mode SET notices_enabled=false WHERE singleton")
	require.NoError(t, inboxMode(c))
	f.newOpen(uuid.NewString(), c.now.Add(48*time.Hour))
	c.now = c.now.Add(24 * time.Hour)
	require.NoError(t, inboxTick(c))
	require.Zero(t, f.count("SELECT count(*) FROM work_outbox WHERE user_id=$1 AND run_at<=$2 AND completed_at IS NULL", f.user, c.now))
	require.Equal(t, 2, f.count("SELECT count(*) FROM work_outbox WHERE user_id=$1 AND outcome='unavailable' AND level=1", f.user))
	c.notices = true
	f.exec("UPDATE work_mode SET notices_enabled=true WHERE singleton")
	require.NoError(t, inboxMode(c))
	f.deliver()
	require.Zero(t, f.read(inboxNotices)["notice_unread"])
	c.now = c.now.Add(24 * time.Hour)
	f.deliver()
	require.Equal(t, 2, f.count("SELECT count(*) FROM work_notices WHERE user_id=$1 AND kind='overdue'", f.user))
}

func TestInboxPostgresReopenAfterLossWhileDraining(t *testing.T) {
	f := newInboxFixture(t)
	c := f.c
	item := f.newOpen(uuid.NewString(), nil)
	former := uuid.NewString()
	f.exec("INSERT INTO users(id,email,display_name,password_hash) VALUES ($1,$2,'Test user','synthetic')", former, former+"@example.invalid")
	f.exec("INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq) VALUES($1,'R1',$2,1,$3,$4,1)", item, former, uuid.NewString(), uuid.NewString())
	require.NoError(t, inboxProject(c, item, "offer.accept"))
	c.mode = "drain"
	f.exec("UPDATE work_mode SET mode='drain' WHERE singleton")
	require.NoError(t, inboxMode(c))
	f.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", former)
	require.NoError(t, c.resample())
	require.Empty(t, f.read(inboxActions)["items"])
	c.mode = "on"
	f.exec("UPDATE work_mode SET mode='on' WHERE singleton")
	require.NoError(t, c.resample())
	reopened := c.now
	require.NoError(t, inboxMode(c))
	current := inboxTestAction(t, f.read(inboxActions), "R1")
	since, err := time.Parse(time.RFC3339Nano, str(current, "available_since"))
	require.NoError(t, err)
	require.True(t, reopened.Equal(since), "reopened at %s, available at %s", reopened, since)
	require.NoError(t, inboxMode(c))
	require.Equal(t, current["action_id"], inboxTestAction(t, f.read(inboxActions), "R1")["action_id"])
}
