package collaboration

import (
	"os"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

const nextSessionReserveFixture = `INSERT INTO work_session_scopes(session_id,node_id,credential_id,worker_id,isolation_ref,allow_files,incarnation,native_generation)
    SELECT $1,gen_random_uuid(),gen_random_uuid(),'synthetic-worker',gen_random_uuid()::text,true,incarnation,1 FROM work_mode WHERE singleton`

func nextSessionDB(t *testing.T) *sessionTestDB {
	t.Helper()
	if os.Getenv("SESSION_TEST_DATABASE_URL") == "" {
		t.Skip("requires isolated SESSION_TEST_DATABASE_URL")
	}
	f := newSessionTestDB(t)
	f.exec(`INSERT INTO runtime_native_bindings(agent_id,operator_id,native_binding,enabled)
        SELECT id,creator_id,'native_binding.v1.'||repeat('b',64),true FROM agents WHERE id=$1`, f.agent)
	f.reserve()
	f.exec(nextSessionReserveFixture, f.session)
	return f
}

func nextSessionJoin(f *sessionTestDB) (string, string) {
	f.t.Helper()
	member, user := id(), f.user()
	f.exec(`INSERT INTO work_session_members(id,session_id,role,token_digest,invite_epoch,created_at,expires_at)
        SELECT $1,$2,'proposer',$3,invite_epoch,now(),now()+interval '1 hour' FROM work_mode WHERE singleton`, member, f.session, id())
	f.exec(`UPDATE work_session_members SET user_id=$2,epoch=1,status='applied',version=2,check_code='123456',applied_at=now(),token_digest=NULL WHERE id=$1`, member, user)
	f.exec(`UPDATE work_session_members SET status='active',version=3,confirmed_at=now(),check_code=NULL WHERE id=$1`, member)
	return member, user
}

func nextSessionDownRefused(f *sessionTestDB, name string) {
	f.t.Helper()
	raw, err := os.ReadFile("../../migrations/" + name + ".down.sql")
	require.NoError(f.t, err)
	tx := f.begin()
	_, err = tx.Exec(f.ctx, strings.TrimSuffix(strings.TrimPrefix(strings.TrimSpace(string(raw)), "BEGIN;"), "COMMIT;"))
	require.ErrorContains(f.t, err, "not empty")
}

func TestNextSessionDatabaseGuardsLegacyAndMemberChanges(t *testing.T) {
	f := nextSessionDB(t)
	reject := func(q string, args ...any) {
		t.Helper()
		_, err := f.pool.Exec(f.ctx, q, args...)
		sessionTestConstraint(t, err)
	}
	reject("UPDATE work_session_scopes SET native_generation=2 WHERE session_id=$1", f.session)
	reject("DELETE FROM work_session_scopes WHERE session_id=$1", f.session)
	reject("UPDATE work_session_scopes SET state='sealed' WHERE session_id=$1", f.session)
	reject("UPDATE work_session_scopes SET worker_id='changed' WHERE session_id=$1", f.session)
	member, user := nextSessionJoin(f)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_sessions s JOIN work_session_scopes x ON x.session_id=s.id WHERE s.id=$1 AND s.revision>=4 AND x.generation=4", f.session))
	f.exec("UPDATE work_session_scopes SET state='sealed' WHERE session_id=$1", f.session)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_fixed_audiences WHERE session_id=$1 AND generation=4 AND jsonb_array_length(members)=1", f.session))
	reject("UPDATE work_session_scopes SET state='gathering' WHERE session_id=$1", f.session)
	reject("UPDATE work_fixed_audiences SET members='[]' WHERE session_id=$1", f.session)
	reject(`INSERT INTO work_session_members(session_id,role,token_digest,invite_epoch,created_at,expires_at)
        VALUES($1,'observer',$2,1,now(),now()+interval '1 hour')`, f.session, id())
	tx := f.begin()
	r := f.run(tx, f.owner, f.agent, nil)
	_, err := tx.Exec(f.ctx, `INSERT INTO work_session_turns(session_id,run_id,executor_id) VALUES ($1,$2,$3)`, f.session, r, f.owner)
	if err == nil {
		err = f.mapRun(tx, r, f.owner, f.agent, f.root, nil, nil)
	}
	if err == nil {
		err = tx.Commit(f.ctx)
	}
	sessionTestConstraint(t, err)
	_ = tx.Rollback(f.ctx)
	f.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", user)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_members WHERE id=$1 AND status='ended'", member))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_session_scopes WHERE session_id=$1 AND generation=5 AND state='sealed'", f.session))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_fixed_audiences WHERE session_id=$1 AND generation=4 AND jsonb_array_length(members)=1", f.session))
	nextSessionDownRefused(f, "129_work_session_scopes")
}

func TestNextSessionDatabaseRefusesConversionAndPending(t *testing.T) {
	f := newSessionTestDB(t)
	f.exec(`INSERT INTO runtime_native_bindings(agent_id,operator_id,native_binding,enabled)
        SELECT id,creator_id,'native_binding.v1.'||repeat('b',64),true FROM agents WHERE id=$1`, f.agent)
	f.reserve()
	tx := f.begin()
	f.turn(tx)
	require.NoError(t, tx.Commit(f.ctx))
	_, err := f.pool.Exec(f.ctx, nextSessionReserveFixture, f.session)
	sessionTestConstraint(t, err)
	f.session, f.root = id(), "work-"+id()
	f.reserve()
	f.exec(nextSessionReserveFixture, f.session)
	nextSessionJoin(f)
	f.exec(`INSERT INTO work_session_members(session_id,role,token_digest,invite_epoch,created_at,expires_at)
        VALUES($1,'observer',$2,1,now(),now()+interval '1 hour')`, f.session, id())
	_, err = f.pool.Exec(f.ctx, "UPDATE work_session_scopes SET state='sealed' WHERE session_id=$1", f.session)
	sessionTestConstraint(t, err)
	require.Zero(t, f.count("SELECT count(*) FROM work_fixed_audiences WHERE session_id=$1", f.session))
}

func TestNextProposalDatabaseRejectsWrongMemberAndUnsafeRollback(t *testing.T) {
	f := nextSessionDB(t)
	member, user := nextSessionJoin(f)
	f.exec("UPDATE work_session_scopes SET state='sealed' WHERE session_id=$1", f.session)
	reserve := `INSERT INTO work_proposal_uploads(upload_id,session_id,member_id,user_id,epoch,generation,media_type,size_bytes,digest,created_at,expires_at)
        SELECT $1,$2,$3,$4,1,generation,'text/plain',$5,$6,now(),now()+interval '30 minutes' FROM work_session_scopes WHERE session_id=$2`
	for _, args := range [][]any{
		{id(), f.session, member, f.owner, 3, fileDigest([]byte("abc"))},
		{id(), f.session, member, user, 0, fileDigest([]byte("abc"))},
		{id(), f.session, member, user, 1 + (10 << 20), fileDigest([]byte("abc"))},
		{id(), f.session, member, user, 3, "invalid"},
	} {
		_, err := f.pool.Exec(f.ctx, reserve, args...)
		sessionTestConstraint(t, err)
	}
	upload := id()
	f.exec(reserve, upload, f.session, member, user, 3, fileDigest([]byte("abc")))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_material_uses WHERE upload_id=$1 AND charged_bytes=3 AND kind='upload' AND released_at IS NULL", upload))
	for _, q := range []string{
		"UPDATE work_proposal_uploads SET size_bytes=4 WHERE upload_id=$1",
		"UPDATE work_proposal_uploads SET digest=repeat('a',64) WHERE upload_id=$1",
		"UPDATE work_material_uses SET charged_bytes=0 WHERE upload_id=$1",
		"DELETE FROM work_material_uses WHERE upload_id=$1",
	} {
		_, err := f.pool.Exec(f.ctx, q, upload)
		sessionTestConstraint(t, err)
	}
	nextSessionDownRefused(f, "130_work_proposal_files")
}

func TestNextProposalSharedQuotaRace(t *testing.T) {
	f := nextSessionDB(t)
	member, user := nextSessionJoin(f)
	f.exec("UPDATE work_session_scopes SET state='sealed' WHERE session_id=$1", f.session)
	tx := f.begin()
	_, err := tx.Exec(f.ctx, `UPDATE work_file_limits SET account_bytes=3 WHERE singleton`)
	require.NoError(t, err)
	insert := `INSERT INTO work_proposal_uploads(upload_id,session_id,member_id,user_id,epoch,generation,media_type,size_bytes,digest,created_at,expires_at)
        SELECT $1,$2,$3,$4,1,generation,'text/plain',3,$5,now(),now()+interval '30 minutes' FROM work_session_scopes WHERE session_id=$2`
	_, err = tx.Exec(f.ctx, insert, id(), f.session, member, user, fileDigest([]byte("abc")))
	require.NoError(t, err)
	err = pgx.BeginFunc(f.ctx, tx, func(inner pgx.Tx) error {
		_, e := inner.Exec(f.ctx, insert, id(), f.session, member, user, fileDigest([]byte("abc")))
		return e
	})
	require.ErrorContains(t, err, "P1162")
	require.NoError(t, tx.Rollback(f.ctx))
}
