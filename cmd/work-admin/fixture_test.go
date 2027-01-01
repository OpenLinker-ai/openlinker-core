package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

type doc = map[string]any

type adminFixture struct {
	t                                  *testing.T
	ctx                                context.Context
	db                                 *pgxpool.Pool
	bin, root, dsn, secret, sharing    string
	pilotSeed                          string
	localMode, localFeatures, localID  string
	build                              string
	step                               int
	deployment, system, lsn            string
	incarnation, modeEpoch, timeline   int64
	keys                               map[string]ed25519.PrivateKey
	ids                                map[string]string
	users, items, ops, jobs, snapshots []string
	policy                             doc
}

func encoded(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return b
}

func checksum(b []byte) string {
	hash := sha256.Sum256(b)
	return hex.EncodeToString(hash[:])
}

func (f *adminFixture) exec(sql string, args ...any) {
	f.t.Helper()
	_, err := f.db.Exec(f.ctx, sql, args...)
	require.NoError(f.t, err)
}

func (f *adminFixture) count(sql string, args ...any) int {
	f.t.Helper()
	var n int
	require.NoError(f.t, f.db.QueryRow(f.ctx, sql, args...).Scan(&n))
	return n
}

func (f *adminFixture) mode() (string, bool) {
	f.t.Helper()
	var mode string
	var verified bool
	require.NoError(f.t, f.db.QueryRow(f.ctx, `SELECT deployment::text,incarnation,mode_epoch,mode,verified,
		(SELECT system_identifier::text FROM pg_control_system()),
		(SELECT timeline_id FROM pg_control_checkpoint()),pg_current_wal_lsn()::text FROM public.work_mode WHERE singleton`).Scan(
		&f.deployment, &f.incarnation, &f.modeEpoch, &mode, &verified, &f.system, &f.timeline, &f.lsn))
	return mode, verified
}

func newAdminFixture(t *testing.T, bin string) *adminFixture {
	t.Helper()
	return setupAdminFixture(t, bin, false)
}

func setupAdminFixture(t *testing.T, bin string, disposable bool) *adminFixture {
	t.Helper()
	dsn := os.Getenv("GOVERNANCE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires dedicated PostgreSQL 16 via GOVERNANCE_TEST_DATABASE_URL")
	}
	ctx := t.Context()
	p, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	var name string
	var version int
	require.NoError(t, p.QueryRow(ctx, "SELECT current_database(),current_setting('server_version_num')::int").Scan(&name, &version))
	require.True(t, strings.HasSuffix(name, "_ops"), "dedicated *_ops database required")
	require.Equal(t, 16, version/10000)
	f := &adminFixture{t: t, ctx: ctx, db: p, root: t.TempDir(), bin: bin, dsn: dsn, secret: uuid.NewString(), keys: map[string]ed25519.PrivateKey{}, ids: map[string]string{}}
	testBuildHash(f)
	require.NoError(t, os.Chmod(f.root, 0700))
	require.Zero(t, f.count("SELECT count(*) FROM public.work_items"), "dedicated database must have no existing items")
	require.Zero(t, f.count("SELECT count(*) FROM public.work_operations"))
	require.Zero(t, f.count("SELECT count(*) FROM public.users"), "isolated test database must not contain existing users")
	require.Zero(t, f.count("SELECT count(*) FROM public.work_accounts"))
	f.exec("UPDATE public.work_mode SET mode='on',verified=true,ready=true,extensions='{}',pilot_users=NULL,notices_enabled=false,sources_enabled=false,p1_sources_enabled=false WHERE singleton")
	f.mode()
	keys := []doc{}
	for _, role := range []string{"governance", "recovery", "reviewer", "reviewer2"} {
		pub, priv, e := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, e)
		f.keys[role], f.ids[role] = priv, uuid.NewString()
		keys = append(keys, doc{"role": strings.TrimSuffix(role, "2"), "key_id": f.ids[role], "ed25519": base64.StdEncoding.EncodeToString(pub)})
	}
	f.policy = doc{"deployment": f.deployment, "incarnation": f.incarnation, "system_identifier": f.system, "timeline": f.timeline, "keys": keys}
	f.writePolicy(f.policy)
	if disposable {
		require.Regexp(t, "^v6_recovery_[0-9a-f]{32}_ops$", name)
		return f
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		err := pgx.BeginFunc(cleanupCtx, p, func(tx pgx.Tx) error {
			for _, op := range []struct {
				q   string
				ids []string
			}{
				{"DELETE FROM work_snapshots WHERE id=ANY($1::uuid[])", f.snapshots},
				{"DELETE FROM work_operations WHERE op_ref=ANY($1::uuid[])", f.ops},
				{"DELETE FROM work_flow_interrupts x USING work_flows f WHERE x.flow_id=f.id AND f.item_id=ANY($1::uuid[])", f.items},
				{"DELETE FROM work_flows WHERE item_id=ANY($1::uuid[])", f.items},
				{"DELETE FROM work_items WHERE id=ANY($1::uuid[])", f.items},
				{"DELETE FROM work_inbox_users WHERE user_id=ANY($1::uuid[])", f.users},
				{"DELETE FROM work_deletion_jobs WHERE id=ANY($1::uuid[])", f.jobs},
				{"DELETE FROM users WHERE id=ANY($1::uuid[])", f.users},
				{"DELETE FROM work_plan_principals WHERE user_id=ANY($1::uuid[])", f.users},
				{"DELETE FROM work_invalidations WHERE user_id=ANY($1::uuid[])", f.users},
				{"DELETE FROM work_accounts WHERE user_id=ANY($1::uuid[])", f.users},
			} {
				if _, e := tx.Exec(cleanupCtx, op.q, op.ids); e != nil {
					return e
				}
			}
			_, e := tx.Exec(cleanupCtx, "UPDATE work_mode SET mode='off',verified=true,ready=true,pilot_users=NULL,notices_enabled=false,sources_enabled=false,p1_sources_enabled=false,extensions='{}' WHERE singleton")
			return e
		})
		if err != nil {
			t.Errorf("test fixture cleanup: %v", err)
		}
	})
	return f
}

func (f *adminFixture) writePolicy(policy doc) {
	f.t.Helper()
	require.NoError(f.t, os.WriteFile(filepath.Join(f.root, "trust.json"), encoded(f.t, policy), 0600))
}

func (f *adminFixture) call(action string, input []byte) (string, string, error) {
	cmd := exec.CommandContext(f.ctx, f.bin, action)
	cmd.Env = []string{"WORK_ADMIN_DATABASE_URL=" + f.dsn, "WORK_ADMIN_DIR=" + f.root, "WORK_BINDING_SECRET=" + f.secret, "AGENT_SHARING_MODE=" + f.sharing, "GORACE=atexit_sleep_ms=0 halt_on_error=1"}
	if f.pilotSeed != "" {
		cmd.Env = append(cmd.Env, "WORK_PILOT_USERS="+f.pilotSeed)
	}
	cmd.Env = append(cmd.Env, "WORK_ITEMS_MODE="+f.localMode, "WORK_EXTENSIONS="+f.localFeatures, "WORK_DEPLOYMENT_ID="+f.localID)
	cmd.Stdin = bytes.NewReader(input)
	var out, diagnostic bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &diagnostic
	err := cmd.Run()
	return out.String(), diagnostic.String(), err
}

func (f *adminFixture) invoke(action string, input any, allowed bool) doc {
	f.t.Helper()
	var raw []byte
	if input != nil {
		switch v := input.(type) {
		case []byte:
			raw = v
		default:
			raw = encoded(f.t, input)
		}
	}
	before := f.sample()
	out, diagnostic, err := f.call(action, raw)
	for _, forbidden := range []string{f.dsn, f.secret, f.root, "private-raw", "example.invalid", "postgres://", "SELECT ", "ERROR:", f.deployment} {
		if strings.Contains(out+diagnostic, forbidden) {
			f.t.Fatal("sensitive material in command output")
		}
	}
	for _, id := range append(append([]string{}, f.users...), f.items...) {
		require.NotContains(f.t, out+diagnostic, id)
	}
	if !allowed {
		require.Error(f.t, err, "unexpected success: %s", action)
		var exit *exec.ExitError
		require.ErrorAs(f.t, err, &exit)
		require.Contains(f.t, []int{2, 3}, exit.ExitCode(), "unexpected command failure for %s", action)
		require.Empty(f.t, out)
		var rejection doc
		require.NoError(f.t, json.Unmarshal([]byte(diagnostic), &rejection))
		reason, ok := rejection["error"].(string)
		require.True(f.t, ok)
		f.evidence(before, action, "single", "rejected", reason, rejection)
		return rejection
	}
	require.NoError(f.t, err, "%s: %s", action, diagnostic)
	require.Empty(f.t, diagnostic)
	var result doc
	require.NoError(f.t, json.Unmarshal([]byte(out), &result))
	f.evidence(before, action, "single", "success", "success", result)
	return result
}

func (f *adminFixture) user() string {
	u := uuid.NewString()
	f.users = append(f.users, u)
	f.exec(`INSERT INTO users(id,email,display_name,password_hash) VALUES($1,$2,'private-raw','synthetic')`, u, u+"@example.invalid")
	return u
}

func (f *adminFixture) item(owner, state string) string {
	i := uuid.NewString()
	f.items = append(f.items, i)
	f.exec(`INSERT INTO work_items(id,item_code,owner_id,state,mode,policy,brief_ref,brief,created_at,published_at,closed_at,body_until,hold_until,closure)
		VALUES($1,$2,$3,$4,'request','independent',$5,'{"title":"private-raw","criteria":[]}',clock_timestamp()-interval '3 hours',
		CASE WHEN $4::text<>'draft' THEN clock_timestamp() END,
		CASE WHEN $4::text='canceled' THEN clock_timestamp() END,
		CASE WHEN $4::text='canceled' THEN clock_timestamp()+interval '90 days' END,
		CASE WHEN $4::text='canceled' THEN clock_timestamp()+interval '365 days' END,
		CASE WHEN $4::text='canceled' THEN 'item_canceled' ELSE '' END)`, i, "private-raw"+i, owner, state, uuid.NewString())
	f.term(i, owner, "O")
	return i
}

func (f *adminFixture) term(i, u, slot string) string {
	term := uuid.NewString()
	f.exec(`INSERT INTO work_terms(id,item_id,slot,user_id,epoch,term_code,person_ref,from_seq)
		SELECT $1,$2,$3,$4,epoch,$5,$6,1 FROM work_accounts WHERE user_id=$4`, term, i, slot, u, uuid.NewString(), uuid.NewString())
	return term
}

func (f *adminFixture) offer(i string, who any) string {
	offer := uuid.NewString()
	f.exec(`INSERT INTO work_offers(id,item_id,slot,owner_term,stage,applicant_id,applicant_epoch,invite_epoch,reason,created_at,expires_at,token_digest,check_code)
		SELECT $1,$2,'L',o.id,CASE WHEN $3::uuid IS NULL THEN 'issued' ELSE 'applied' END,$3,a.epoch,m.invite_epoch,'private-raw',
		clock_timestamp(),clock_timestamp()+interval '1 hour',CASE WHEN $3::uuid IS NULL THEN $4 END,CASE WHEN $3::uuid IS NOT NULL THEN '123456' END
		FROM work_terms o CROSS JOIN work_mode m LEFT JOIN work_accounts a ON a.user_id=$3 WHERE o.item_id=$2 AND o.slot='O'`, offer, i, who, uuid.NewString())
	return offer
}

func (f *adminFixture) operation(u, realm, state string) string {
	op := uuid.NewString()
	f.ops = append(f.ops, op)
	f.exec(`INSERT INTO work_operations(op_ref,realm,user_id,epoch,intent_id,kind,target,key_digest,fingerprint,mode_epoch,incarnation,state,issued_at,admit_until,retain_until,result)
		SELECT $1,$2,$3,a.epoch,$4,CASE WHEN $2::text='access' THEN 'access.end' ELSE 'item.cancel' END,'{}',$5,'private-raw',
		CASE WHEN $2::text='access' THEN m.control_epoch ELSE m.mode_epoch END,m.incarnation,$6,
		clock_timestamp()-interval '1 hour',clock_timestamp()+interval '1 hour',clock_timestamp()+interval '24 hours',
		CASE WHEN $6::text='committed' THEN '{"outcome":"done"}'::jsonb END FROM work_mode m JOIN work_accounts a ON a.user_id=$3`, op, realm, u, uuid.NewString(), uuid.NewString(), state)
	return op
}

func (f *adminFixture) job(age string) string {
	job := uuid.NewString()
	f.jobs = append(f.jobs, job)
	f.exec(`INSERT INTO work_deletion_jobs(id,medium,locator,created_at) VALUES ($1,'private-raw',gen_random_uuid(),clock_timestamp()-$2::interval)`, job, age)
	return job
}

func (f *adminFixture) review(owner, lead, reviewer string, accepted bool) (string, string) {
	i := f.item(owner, "working")
	l, r := f.term(i, lead, "L"), f.term(i, reviewer, "R1")
	d, q := uuid.NewString(), uuid.NewString()
	err := pgx.BeginFunc(f.ctx, f.db, func(tx pgx.Tx) error {
		for _, stmt := range []struct {
			q    string
			args []any
		}{
			{`INSERT INTO work_deliveries(id,item_id,version,lead_term,summary,receipt_ref) VALUES ($1,$2,1,$3,'private-raw',$4)`, []any{d, i, l, uuid.NewString()}},
			{`INSERT INTO work_recipients(item_id,delivery_id,term_id,slot,person_ref) SELECT item_id,$1,id,slot,person_ref FROM work_terms WHERE item_id=$2`, []any{d, i}},
			{`INSERT INTO work_reviews(id,item_id,delivery_id,lead_term,reviewer_term,review_mode,status) VALUES($1,$2,$3,$4,$5,'single','pending')`, []any{q, i, d, l, r}},
			{`UPDATE work_items SET state='review',next_version=2 WHERE id=$1`, []any{i}},
		} {
			if _, e := tx.Exec(f.ctx, stmt.q, stmt.args...); e != nil {
				return e
			}
		}
		if accepted {
			if _, e := tx.Exec(f.ctx, `INSERT INTO work_decisions(item_id,review_id,actor_term,seq,outcome,decision_ref) VALUES($1,$2,$3,2,'accepted',$4)`, i, q, r, uuid.NewString()); e != nil {
				return e
			}
			if _, e := tx.Exec(f.ctx, `UPDATE work_reviews SET status='accepted',closed_at=clock_timestamp() WHERE id=$1`, q); e != nil {
				return e
			}
			if _, e := tx.Exec(f.ctx, `UPDATE work_items SET state='accepted',accepted_delivery_id=$2,closed_at=clock_timestamp(),body_until=clock_timestamp()+interval '90 days',hold_until=clock_timestamp()+interval '365 days',closure='accepted' WHERE id=$1`, i, d); e != nil {
				return e
			}
		}
		return nil
	})
	require.NoError(f.t, err)
	return i, q
}

func (f *adminFixture) statement(action, caseRef string, scope doc) doc {
	f.mode()
	var now time.Time
	require.NoError(f.t, f.db.QueryRow(f.ctx, "SELECT clock_timestamp()").Scan(&now))
	return doc{"action": action, "deployment": f.deployment, "mode_epoch": f.modeEpoch, "incarnation": f.incarnation,
		"case_ref": caseRef, "scope": scope, "issued_at": now.UTC().Format(time.RFC3339Nano), "expires_at": now.Add(10 * time.Minute).UTC().Format(time.RFC3339Nano)}
}

func (f *adminFixture) signed(statement doc, roles ...string) doc {
	return f.signedRaw(encoded(f.t, statement), roles...)
}

func (f *adminFixture) signedRaw(statement []byte, roles ...string) doc {
	members := []doc{}
	for _, role := range roles {
		signature := ed25519.Sign(f.keys[role], statement)
		members = append(members, doc{"key_id": f.ids[role], "signature": base64.StdEncoding.EncodeToString(signature)})
	}
	return doc{"statement": base64.StdEncoding.EncodeToString(statement), "approvals": members}
}

func (f *adminFixture) status(want string, verified bool) {
	f.t.Helper()
	mode, ok := f.mode()
	require.Equal(f.t, want, mode)
	require.Equal(f.t, verified, ok)
}

func copyDoc(source doc) doc {
	copy := doc{}
	for k, v := range source {
		copy[k] = v
	}
	return copy
}

func category(t *testing.T, report doc, name string) int {
	t.Helper()
	categories, ok := report["categories"].(doc)
	require.True(t, ok)
	row, ok := categories[name].(doc)
	require.True(t, ok, fmt.Sprintf("missing category %s", name))
	require.Contains(t, row, "oldest_seconds")
	return int(row["count"].(float64))
}
