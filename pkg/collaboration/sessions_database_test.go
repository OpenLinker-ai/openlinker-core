package collaboration

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

type sessionTestDB struct {
	t                           *testing.T
	pool                        *pgxpool.Pool
	ctx                         context.Context
	owner, agent, session, root string
}

func sessionTestUUID() string { return uuid.NewString() }

func newSessionTestDB(t *testing.T) *sessionTestDB {
	t.Helper()
	dsn := os.Getenv("SESSION_TEST_DATABASE_URL")
	if dsn == "" {
		dsn = os.Getenv("TEST_DATABASE_URL")
	}
	if dsn == "" {
		t.Skip("a migrated PostgreSQL test database is required")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	t.Cleanup(cancel)
	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	f := &sessionTestDB{t: t, ctx: ctx, pool: pool, session: sessionTestUUID(), root: "work-" + sessionTestUUID()}
	f.owner = f.user()
	f.agent = f.newAgent(f.owner)
	return f
}

func (f *sessionTestDB) exec(q string, args ...any) {
	f.t.Helper()
	_, err := f.pool.Exec(f.ctx, q, args...)
	require.NoError(f.t, err)
}

func (f *sessionTestDB) count(q string, args ...any) int {
	f.t.Helper()
	var n int
	require.NoError(f.t, f.pool.QueryRow(f.ctx, q, args...).Scan(&n))
	return n
}

func (f *sessionTestDB) user() string {
	f.t.Helper()
	user := sessionTestUUID()
	f.exec("INSERT INTO users(id,email,password_hash,display_name,is_creator,creator_verified) VALUES($1,$2,'x','Session test',true,true)", user, "session-"+user+"@example.test")
	return user
}

func (f *sessionTestDB) newAgent(owner string) string {
	f.t.Helper()
	agent := sessionTestUUID()
	f.exec(`INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents,tags,lifecycle_status,visibility,certification_status,connection_mode)
VALUES($1,$2,$3,'Session','Session integration fixture',$4,0,'{}','active','public','unreviewed','runtime')`, agent, owner, "session-"+agent, "openlinker-runtime://"+agent)
	return agent
}

func (f *sessionTestDB) begin() pgx.Tx {
	f.t.Helper()
	tx, err := f.pool.Begin(f.ctx)
	require.NoError(f.t, err)
	f.t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

const sessionReserveSQL = `INSERT INTO work_sessions(id,owner_id,owner_epoch,agent_id,root_context_id,reserved,title)
VALUES($1,$2,1,$3,$4,true,'Shared')`

func (f *sessionTestDB) reserve() {
	f.t.Helper()
	f.exec(sessionReserveSQL, f.session, f.owner, f.agent, f.root)
}

func (f *sessionTestDB) run(tx pgx.Tx, owner, agent string, replay any) string {
	f.t.Helper()
	r := sessionTestUUID()
	_, err := tx.Exec(f.ctx, `INSERT INTO runs(id,user_id,agent_id,input,cost_cents,platform_fee_cents,creator_revenue_cents,source,connection_mode_snapshot,idempotency_key_hash,idempotency_fingerprint,dispatch_deadline_at,run_deadline_at,replay_of_run_id)
VALUES($1,$2,$3,'{"message":"visible"}',0,0,0,'web','runtime',sha256($4),sha256($4),now()+interval '5 minutes',now()+interval '10 minutes',$5)`, r, owner, agent, []byte(r), replay)
	require.NoError(f.t, err)
	return r
}

const sessionMapSQL = `INSERT INTO a2a_context_mappings(run_id,user_id,agent_id,protocol_context_id,protocol_task_id,root_context_id,parent_run_id,caller_agent_id,target_agent_id,source)
VALUES($1,$2,$3,$4,$5,$4,$6,$7,$3,$8)`

func (f *sessionTestDB) mapRun(tx pgx.Tx, r, owner, agent, root string, parent, caller any) error {
	f.t.Helper()
	source := "a2a_protocol"
	if parent != nil {
		source = "agent_delegation"
	}
	_, err := tx.Exec(f.ctx, sessionMapSQL, r, owner, agent, root, r, parent, caller, source)
	return err
}

func (f *sessionTestDB) turn(tx pgx.Tx) string {
	f.t.Helper()
	r := f.run(tx, f.owner, f.agent, nil)
	_, err := tx.Exec(f.ctx, `INSERT INTO work_session_turns(session_id,run_id,executor_id) VALUES($1,$2,$3)`, f.session, r, f.owner)
	require.NoError(f.t, err)
	require.NoError(f.t, f.mapRun(tx, r, f.owner, f.agent, f.root, nil, nil))
	return r
}

func sessionTestConstraint(t *testing.T, err error) {
	t.Helper()
	var pe *pgconn.PgError
	require.True(t, errors.As(err, &pe), "expected a database constraint, got %v", err)
	require.Contains(t, []string{"23514", "23505", "23503"}, pe.Code, pe.Message)
}

func TestSessionRootEnforcesEffectiveKeyWithoutChangingLegacyMappings(t *testing.T) {
	f := newSessionTestDB(t)
	f.reserve()
	other := f.user()
	spaces := "\t\n\v\f\r \u0085\u00a0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a\u2028\u2029\u202f\u205f\u3000"
	insert := func(owner, root, protocol string) error {
		return pgx.BeginFunc(f.ctx, f.pool, func(tx pgx.Tx) error {
			run := f.run(tx, owner, f.agent, nil)
			_, err := tx.Exec(f.ctx, `INSERT INTO a2a_context_mappings(run_id,user_id,agent_id,protocol_context_id,protocol_task_id,root_context_id)
				VALUES ($1,$2,$3,$4,'task',$5)`, run, owner, f.agent, protocol, root)
			return err
		})
	}
	for _, space := range spaces {
		sessionTestConstraint(t, insert(f.owner, f.root+string(space), "ordinary"))
	}
	sessionTestConstraint(t, insert(f.owner, spaces+f.root, "ordinary"))
	sessionTestConstraint(t, insert(f.owner, spaces, spaces+f.root+spaces))
	require.NoError(t, insert(f.owner, "ordinary", f.root))
	require.NoError(t, insert(other, spaces+f.root+spaces, "ordinary"))
	require.Equal(t, 1, f.count("SELECT count(*) FROM a2a_context_mappings WHERE user_id=$1 AND root_context_id=$2", other, spaces+f.root+spaces))
	require.NoError(t, insert(f.owner, spaces+"ordinary"+spaces, "ordinary"))
	legacy := "work-" + sessionTestUUID()
	require.NoError(t, insert(f.owner, spaces+legacy+spaces, "ordinary"))
	_, err := f.pool.Exec(f.ctx, sessionReserveSQL, sessionTestUUID(), f.owner, f.agent, legacy)
	sessionTestConstraint(t, err)
}

func TestSessionRootRejectsOrdinaryWritesAndForgedParents(t *testing.T) {
	f := newSessionTestDB(t)
	f.reserve()
	tx := f.begin()
	first := f.turn(tx)
	require.NoError(t, tx.Commit(f.ctx))
	other := f.newAgent(f.owner)
	for _, kind := range []string{"rest", "forged-parent", "other-agent", "replay", "unrelated-parent", "different-root", "wrong-caller", "different-user", "cycle", "parent-missing-mapping", "turn-without-mapping", "unrelated-legacy-mapping"} {
		t.Run(kind, func(t *testing.T) {
			tx, err := f.pool.Begin(f.ctx)
			require.NoError(t, err)
			defer tx.Rollback(f.ctx)
			owner, agent, root := f.owner, f.agent, f.root
			var parent, caller, replay any
			var delegation bool
			switch kind {
			case "forged-parent":
				parent, caller = first, f.agent
			case "other-agent":
				agent = other
			case "replay":
				replay = first
			case "unrelated-parent", "parent-missing-mapping":
				p := f.run(tx, owner, agent, nil)
				if kind == "unrelated-parent" {
					require.NoError(t, f.mapRun(tx, p, owner, agent, "unrelated", nil, nil))
				}
				agent, parent, caller, delegation = other, p, f.agent, true
			case "wrong-caller":
				agent, parent, caller, delegation = other, first, other, true
			case "different-root":
				root, agent, parent, caller, delegation = "another", other, first, f.agent, true
			case "different-user":
				owner, agent, parent, caller, delegation = f.user(), other, first, f.agent, true
			case "cycle":
				parent, caller, delegation = f.run(tx, owner, other, nil), other, true
			}
			child := f.run(tx, owner, agent, replay)
			if kind == "turn-without-mapping" {
				_, err = tx.Exec(f.ctx, `INSERT INTO work_session_turns(session_id,run_id,executor_id) VALUES($1,$2,$3)`, f.session, child, f.owner)
			} else if kind == "unrelated-legacy-mapping" {
				err = f.mapRun(tx, child, owner, agent, "legacy", nil, nil)
				if err == nil {
					_, err = tx.Exec(f.ctx, "UPDATE a2a_context_mappings SET root_context_id=$2 WHERE run_id=$1", child, root)
				}
			} else {
				err = f.mapRun(tx, child, owner, agent, root, parent, caller)
			}
			if err == nil && delegation {
				_, err = tx.Exec(f.ctx, `INSERT INTO run_delegations(child_run_id,parent_run_id,caller_agent_id) VALUES($1,$2,$3)`, child, parent, caller)
			}
			if err == nil && kind == "cycle" {
				err = f.mapRun(tx, parent.(string), owner, other, root, child, f.agent)
				if err == nil {
					_, err = tx.Exec(f.ctx, `INSERT INTO run_delegations(child_run_id,parent_run_id,caller_agent_id) VALUES($1,$2,$3)`, parent, child, f.agent)
				}
			}
			if err == nil && kind == "replay" {
				_, err = tx.Exec(f.ctx, "SET CONSTRAINTS work_session_root_guard IMMEDIATE")
			}
			if err == nil {
				err = tx.Commit(f.ctx)
			}
			sessionTestConstraint(t, err)
		})
	}
	require.Equal(t, 1, f.count("SELECT count(*) FROM a2a_context_mappings WHERE user_id=$1 AND root_context_id=$2", f.owner, f.root))
	for _, q := range []string{
		"UPDATE work_sessions SET root_context_id='other' WHERE id=$1",
		"UPDATE work_sessions SET reserved=false WHERE id=$1",
		"DELETE FROM work_sessions WHERE id=$1",
		"DELETE FROM work_session_turns WHERE session_id=$1",
		"UPDATE a2a_context_mappings SET root_context_id='ordinary' WHERE run_id=(SELECT run_id FROM work_session_turns WHERE session_id=$1)",
		"DELETE FROM a2a_context_mappings WHERE run_id=(SELECT run_id FROM work_session_turns WHERE session_id=$1)",
	} {
		_, err := f.pool.Exec(f.ctx, q, f.session)
		sessionTestConstraint(t, err)
	}
}

func TestSessionRootAcceptsRealDescendantsOnlyAndLeavesOtherUsersIndependent(t *testing.T) {
	f := newSessionTestDB(t)
	f.reserve()
	tx := f.begin()
	parent, caller := f.turn(tx), f.agent
	require.NoError(t, tx.Commit(f.ctx))
	first := parent
	for k := 0; k < 3; k++ {
		tx = f.begin()
		agent := f.newAgent(f.owner)
		child := f.run(tx, f.owner, agent, nil)
		require.NoError(t, f.mapRun(tx, child, f.owner, agent, f.root, parent, caller))
		_, err := tx.Exec(f.ctx, `INSERT INTO run_delegations(child_run_id,parent_run_id,caller_agent_id) VALUES($1,$2,$3)`, child, parent, caller)
		require.NoError(t, err)
		require.NoError(t, tx.Commit(f.ctx))
		parent, caller = child, agent
	}
	_, err := f.pool.Exec(f.ctx, "DELETE FROM run_delegations WHERE child_run_id=$1", parent)
	sessionTestConstraint(t, err)
	_, err = f.pool.Exec(f.ctx, "UPDATE run_delegations SET parent_run_id=$1 WHERE child_run_id=$2", first, parent)
	sessionTestConstraint(t, err)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
	other := f.user()
	tx = f.begin()
	r := f.run(tx, other, f.agent, nil)
	require.NoError(t, f.mapRun(tx, r, other, f.agent, f.root, nil, nil))
	require.NoError(t, tx.Commit(f.ctx))
	_, err = f.pool.Exec(f.ctx, sessionReserveSQL, sessionTestUUID(), other, f.agent, f.root)
	sessionTestConstraint(t, err)
	tx = f.begin()
	root := "legacy-" + sessionTestUUID()
	source := f.run(tx, f.owner, f.agent, nil)
	require.NoError(t, f.mapRun(tx, source, f.owner, f.agent, root, nil, nil))
	require.NoError(t, tx.Commit(f.ctx))
	tx = f.begin()
	followup := f.run(tx, f.owner, f.agent, nil)
	require.NoError(t, f.mapRun(tx, followup, f.owner, f.agent, root, nil, nil))
	require.NoError(t, tx.Commit(f.ctx))
	_, err = f.pool.Exec(f.ctx, sessionReserveSQL, sessionTestUUID(), f.owner, caller, root)
	sessionTestConstraint(t, err)
}

func TestSessionRootSerializesLegacyWriterAndReservation(t *testing.T) {
	for _, first := range []string{"legacy", "reserve", "legacy-alias", "reserve-alias"} {
		t.Run(first, func(t *testing.T) {
			f := newSessionTestDB(t)
			a, b := f.begin(), f.begin()
			legacyTx, reserveTx := a, b
			reserveFirst := strings.HasPrefix(first, "reserve")
			if reserveFirst {
				legacyTx, reserveTx = b, a
			}
			legacyRoot := f.root
			if strings.HasSuffix(first, "-alias") {
				legacyRoot += "\u3000"
			}
			run := f.run(legacyTx, f.owner, f.agent, nil)
			reserve := func() error {
				_, err := reserveTx.Exec(f.ctx, sessionReserveSQL, f.session, f.owner, f.agent, f.root)
				return err
			}
			legacy := func() error { return f.mapRun(legacyTx, run, f.owner, f.agent, legacyRoot, nil, nil) }
			wins, loses := legacy, reserve
			if reserveFirst {
				wins, loses = reserve, legacy
			}
			require.NoError(t, wins())
			pid := b.Conn().PgConn().PID()
			done := make(chan error, 1)
			go func() {
				err := loses()
				if err == nil {
					err = b.Commit(f.ctx)
				}
				done <- err
			}()
			require.Eventually(t, func() bool {
				return f.count("SELECT count(*) FROM pg_stat_activity WHERE pid=$1 AND wait_event_type='Lock'", pid) == 1
			}, 4*time.Second, 10*time.Millisecond)
			require.NoError(t, a.Commit(f.ctx))
			sessionTestConstraint(t, <-done)
		})
	}
}

func TestSessionMigrationRefusesRollbackAfterReservation(t *testing.T) {
	f := newSessionTestDB(t)
	f.reserve()
	raw, err := os.ReadFile("../../migrations/113_work_sessions.down.sql")
	require.NoError(t, err)
	tx := f.begin()
	_, err = tx.Exec(f.ctx, strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(string(raw)), "BEGIN;"), "COMMIT;"))
	require.ErrorContains(t, err, "work session")
}

func TestSessionDatabaseKeepsPrivateWaitOutOfReservedRootsInEitherOrder(t *testing.T) {
	f := newSessionTestDB(t)
	if f.count("SELECT count(*) WHERE to_regclass('public.run_interaction_policies') IS NOT NULL") == 0 {
		t.Skip("requires interaction policies")
	}
	f.reserve()
	const policy = `INSERT INTO run_interaction_policies(run_id,agent_id,owner_id,version,audience,can_wait,rule,required_features)
		VALUES($1,$2,$3,1,'owner',true,'{"question":true}',ARRAY['interaction.v1'])`
	tx := f.begin()
	direct := f.turn(tx)
	require.NoError(t, tx.Commit(f.ctx))
	_, err := f.pool.Exec(f.ctx, policy, direct, f.agent, f.owner)
	sessionTestConstraint(t, err)
	tx = f.begin()
	run := f.turn(tx)
	_, err = tx.Exec(f.ctx, policy, run, f.agent, f.owner)
	if err == nil {
		err = tx.Commit(f.ctx)
	}
	sessionTestConstraint(t, err)
	childAgent := f.newAgent(f.owner)
	tx = f.begin()
	child := f.run(tx, f.owner, childAgent, nil)
	require.NoError(t, f.mapRun(tx, child, f.owner, childAgent, f.root, direct, f.agent))
	_, err = tx.Exec(f.ctx, "INSERT INTO run_delegations(child_run_id,parent_run_id,caller_agent_id) VALUES($1,$2,$3)", child, direct, f.agent)
	require.NoError(t, err)
	require.NoError(t, tx.Commit(f.ctx))
	_, err = f.pool.Exec(f.ctx, policy, child, childAgent, f.owner)
	sessionTestConstraint(t, err)
	tx = f.begin()
	private := f.run(tx, f.owner, childAgent, nil)
	_, err = tx.Exec(f.ctx, policy, private, childAgent, f.owner)
	require.NoError(t, err)
	root := "old-" + sessionTestUUID()
	require.NoError(t, f.mapRun(tx, private, f.owner, childAgent, root, nil, nil))
	require.NoError(t, tx.Commit(f.ctx))
	require.Equal(t, 1, f.count("SELECT count(*) WHERE work_session_private_root($1,$2)", f.owner, root))
	require.Zero(t, f.count("SELECT count(*) WHERE work_session_private_root($1,$2)", f.owner, f.root))
	f.exec("UPDATE a2a_context_mappings SET protocol_context_id='preserve-old-update' WHERE run_id=$1", private)
}

func TestSessionDatabaseRevokesPendingMembershipAndBodyInAccountTransaction(t *testing.T) {
	f := newSessionTestDB(t)
	f.reserve()
	guest, member, proposal := f.user(), sessionTestUUID(), sessionTestUUID()
	f.exec(`INSERT INTO work_session_members(id,session_id,role,token_digest,invite_epoch,created_at,expires_at)
		VALUES($1,$2,'proposer',$3,1,now(),now()+interval '1 hour')`, member, f.session, sessionTestUUID())
	f.exec(`UPDATE work_session_members SET user_id=$2,epoch=1,check_code='123456',version=2,status='applied',applied_at=now(),token_digest=NULL WHERE id=$1`, member, guest)
	f.exec(`UPDATE work_session_members SET status='active',version=3,confirmed_at=now(),check_code=NULL WHERE id=$1`, member)
	f.exec(`INSERT INTO work_session_proposals(id,session_id,member_id,proposer_id,epoch,member_version,body,created_at,expires_at)
		VALUES($1,$2,$3,$4,1,3,'pending text',now(),now()+interval '1 hour')`, proposal, f.session, member, guest)
	tx := f.begin()
	_, err := tx.Exec(f.ctx, "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", guest)
	require.NoError(t, err)
	var closed bool
	err = tx.QueryRow(f.ctx, `SELECT m.status='ended' AND p.body IS NULL AND p.state='revoked' FROM work_session_members m
		JOIN work_session_proposals p ON p.member_id=m.id WHERE p.id=$1`, proposal).Scan(&closed)
	require.NoError(t, err)
	require.True(t, closed)
	require.NoError(t, tx.Rollback(f.ctx))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_proposals WHERE id=$1 AND state='pending' AND body='pending text'", proposal))
	f.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.owner)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_proposals WHERE id=$1 AND state='revoked' AND body IS NULL", proposal))
}

func TestSessionDatabaseDoesNotRegisterPrivateFlowOrInteractionHistory(t *testing.T) {
	if os.Getenv("SESSION_TEST_DATABASE_URL") == "" {
		t.Skip("requires a dedicated database")
	}
	f := newSessionTestDB(t)
	if f.count("SELECT count(*) WHERE to_regclass('public.workflow_private_children') IS NOT NULL AND to_regclass('public.run_interaction_policies') IS NOT NULL") == 0 {
		t.Skip("requires interaction and flow migrations")
	}
	for _, kind := range []string{"flow", "interaction"} {
		t.Run(kind, func(t *testing.T) {
			tx := f.begin()
			_, err := tx.Exec(f.ctx, `UPDATE work_mode SET mode='on',extensions='{"sessions":"on"}',verified=true,ready=true WHERE singleton`)
			require.NoError(t, err)
			run := f.run(tx, f.owner, f.agent, nil)
			root := "ctx-" + run
			require.NoError(t, f.mapRun(tx, run, f.owner, f.agent, root, nil, nil))
			if kind == "flow" {
				_, err = tx.Exec(f.ctx, "INSERT INTO workflow_private_children(run_id,workflow_run_id) VALUES($1,$2)", run, sessionTestUUID())
			} else {
				_, err = tx.Exec(f.ctx, `INSERT INTO run_interaction_policies(run_id,agent_id,owner_id,version,audience,can_wait,rule,required_features)
					VALUES($1,$2,$3,1,'owner',true,'{"question":true}',ARRAY['interaction.v1'])`, run, f.agent, f.owner)
			}
			require.NoError(t, err)
			require.NoError(t, tx.Commit(f.ctx))
			require.Zero(t, f.count("SELECT count(*) FROM work_sessions WHERE owner_id=$1 AND root_context_id=$2", f.owner, root))
			require.Zero(t, f.count("SELECT count(*) FROM work_session_turns WHERE run_id=$1", run))
			require.Equal(t, 1, f.count("SELECT count(*) WHERE work_session_private_root($1,$2)", f.owner, root))
		})
	}
}
