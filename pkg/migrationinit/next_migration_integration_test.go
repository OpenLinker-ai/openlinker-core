package migrationinit

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const inboxCatalogDigest = "a67e646fd77712b8dcf4bb3217b62b662976a70b4e08ed87b9ca9d0fe5202545"
const frozenCollaborationSQL = "902fdd031f38ddcc3452fd1b86e3c89057efa58ea7c06b093a2443f0130853d2"
const legacyDeskHistory = `
	INSERT INTO public.users(id,email,display_name,password_hash)
	VALUES('e018023f-f8be-415f-baff-74c906be6124','v6-desk-migration@example.invalid','Desk','synthetic');
	INSERT INTO public.work_items(id,item_code,owner_id,state,mode,policy,brief_ref,brief,published_at,draft_until)
	VALUES('ef65829e-0899-4892-9c93-ea1dcb116de1','v6-desk-migration','e018023f-f8be-415f-baff-74c906be6124','open','request','independent','fixture','{}',clock_timestamp(),NULL);
	INSERT INTO public.work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq)
	SELECT id,'O',owner_id,1,'fixture-desk','fixture-desk',1 FROM public.work_items WHERE item_code='v6-desk-migration';
	INSERT INTO public.work_inbox_users(user_id,epoch,preference_version)
	SELECT owner_id,1,7 FROM public.work_items WHERE item_code='v6-desk-migration';
	INSERT INTO public.work_inbox_entries(item_id,user_id,epoch,kind,slot,term_id,source_id,available_since)
	SELECT i.id,t.user_id,1,'fill_seat','L',t.id,gen_random_uuid(),clock_timestamp()
	FROM public.work_terms t JOIN public.work_items i ON i.id=t.item_id WHERE i.item_code='v6-desk-migration'`
const scopedSession = nativePrincipals + nativeEnrollment + `;
	UPDATE runtime_native_bindings SET enabled=true;
	INSERT INTO work_sessions(owner_id,owner_epoch,agent_id,root_context_id,reserved,title)
	SELECT operator_id,1,agent_id,'work-' || gen_random_uuid()::text,true,'Migration scope' FROM runtime_native_bindings;
	INSERT INTO work_session_scopes(session_id,incarnation,node_id,credential_id,worker_id,isolation_ref,allow_files,native_generation)
	SELECT s.id,m.incarnation,gen_random_uuid(),gen_random_uuid(),'migration-worker','fixture',true,2
	FROM work_sessions s CROSS JOIN work_mode m WHERE s.title='Migration scope' AND m.singleton`
const occupiedRuntime = `
	INSERT INTO users(email,password_hash,display_name,is_creator) VALUES ('runtime@example.invalid','fixture','Runtime',true);
	INSERT INTO agents(creator_id,slug,name,description,endpoint_url,connection_mode,price_per_call_cents)
	SELECT id,'migration-agent','Agent','Synthetic','openlinker-runtime://migration-agent','runtime',0 FROM users;
	INSERT INTO agent_tokens(agent_id,creator_user_id,name,prefix,token_hash,scopes,status,redeemed_at)
	SELECT id,creator_id,'Fixture','ol_agent_123456789abc','fixture',ARRAY['agent:call','agent:pull'],'active_runtime',now() FROM agents;
	INSERT INTO runtime_nodes(node_id,display_name,device_certificate_serial,device_public_key_thumbprint,node_version,
		protocol_version,runtime_contract_id,runtime_contract_digest,features,capacity,inflight,last_seen_at)
	SELECT gen_random_uuid(),'Node',repeat('a',32),repeat('b',64),'test-v2',2,runtime_contract_id,runtime_contract_digest,
		ARRAY['assignment_confirm','cancel','event_ack','interaction.question.v1','interaction.v1','lease_fence',
			'persistent_spool','renew','result_ack','resume','session_drain'],1,1,now() FROM runtime_schema_contracts WHERE is_current;
	INSERT INTO runtime_sessions(runtime_session_id,node_id,agent_id,credential_id,worker_id,session_epoch,device_certificate_serial,
		node_version,protocol_version,runtime_contract_id,runtime_contract_digest,features,capacity,inflight,attached_core_instance_id,connected_at,heartbeat_at)
	SELECT gen_random_uuid(),n.node_id,t.agent_id,t.id,'fixture-worker',1,n.device_certificate_serial,n.node_version,2,
		n.runtime_contract_id,n.runtime_contract_digest,n.features,1,1,gen_random_uuid(),now(),now() FROM runtime_nodes n CROSS JOIN agent_tokens t;
	INSERT INTO runtime_session_attachments(runtime_session_id,core_instance_id,attachment_kind,attached_at)
	SELECT runtime_session_id,attached_core_instance_id,'connected',now() FROM runtime_sessions;
	INSERT INTO runs(user_id,agent_id,input,cost_cents,platform_fee_cents,creator_revenue_cents,source,
		idempotency_key_hash,idempotency_fingerprint,connection_mode_snapshot,dispatch_deadline_at,run_deadline_at)
	SELECT creator_id,id,'{}',0,0,0,'api',decode(repeat('a',64),'hex'),decode(repeat('b',64),'hex'),
		'runtime',now()+interval '1 minute',now()+interval '10 minutes' FROM agents;
	INSERT INTO run_attempts(run_id,agent_id,offer_no,attempt_no,executor_type,lease_id,fencing_token,runtime_token_id,
		runtime_worker_id,runtime_session_id,node_id,offered_by_core_instance_id,attached_core_instance_id,offered_at,
		offer_expires_at,accepted_at,lease_expires_at,attempt_deadline_at,slot_acquired_at,active_runtime_session_id,runtime_attachment_id)
	SELECT r.id,r.agent_id,1,1,'runtime',gen_random_uuid(),1,s.credential_id,s.worker_id,s.runtime_session_id,s.node_id,
		s.attached_core_instance_id,s.attached_core_instance_id,now(),now()+interval '30 seconds',now(),now()+interval '3 minutes',
		now()+interval '5 minutes',now(),s.runtime_session_id,a.id FROM runs r JOIN runtime_sessions s USING(agent_id)
		JOIN runtime_session_attachments a ON a.runtime_session_id=s.runtime_session_id;
	UPDATE runs r SET dispatch_state='executing',offer_count=1,attempt_count=1,latest_attempt_id=a.id,active_attempt_id=a.id,
		lease_id=a.lease_id,fencing_token=1,executor_type='runtime',active_core_instance_id=a.attached_core_instance_id,
		runtime_node_id=a.node_id,runtime_worker_id=a.runtime_worker_id,runtime_session_id=a.runtime_session_id,lease_token_id=a.runtime_token_id,
		lease_offered_at=a.offered_at,lease_accepted_at=a.accepted_at,lease_expires_at=a.lease_expires_at,attempt_deadline_at=a.attempt_deadline_at
	FROM run_attempts a WHERE a.run_id=r.id;`

func TestCollaborationMigrationNextManifest(t *testing.T) {
	frozen, err := filepath.Glob("../../migrations/11[0-8]_*.sql")
	if err != nil {
		t.Fatal(err)
	}
	history := sha256.New()
	for _, file := range frozen {
		body, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(history, "%s:%x\n", filepath.Base(file), sha256.Sum256(body))
	}
	if len(frozen) != 18 || fmt.Sprintf("%x", history.Sum(nil)) != frozenCollaborationSQL {
		t.Fatal("the registered 110–118 migrations must remain byte-for-byte unchanged")
	}
	if coreCatalogs[118].Digest != inboxCatalogDigest || coreCatalogs[118].Tables != 198 || coreCatalogs[118].Columns != 2069 {
		t.Fatalf("wrong Core 118 predecessor %+v", coreCatalogs[118])
	}
	if CoreVersion < 135 || CoreVersion != CoreShapeVersion {
		t.Fatalf("missing measured Core 119–135 release, schema=%d catalog=%d", CoreVersion, CoreShapeVersion)
	}
	seen := map[string]bool{inboxCatalogDigest: true}
	refusal := map[int64]bool{}
	for _, fixture := range occupiedDownCases {
		refusal[fixture.version] = true
	}
	for version := int64(119); version <= CoreVersion; version++ {
		if !refusal[version] {
			t.Errorf("Core %d has no occupied rollback case", version)
		}
		shape, ok := expectedCoreShape(version)
		if !ok || len(shape.Digest) != 64 || seen[shape.Digest] || shape.RuntimeSchemas != 15 || shape.WorkInboxStates != 1 {
			t.Fatalf("missing or repeated catalog for %d: %+v", version, shape)
		}
		seen[shape.Digest] = true
		source, ok := coreMigrationSources[version]
		if !ok || len(source.SHA256) != 64 || source.Name == "" {
			t.Fatalf("missing source for %d", version)
		}
		snapshot := Snapshot{Core: MigrationTableState{Exists: true, Rows: 1, Version: version}, CoreShape: shape,
			NonBookkeepingObjects: shape.Tables, CallbackOwnerIndexValid: true}
		if current, err := snapshot.ValidateCoreUp(); err != nil || current != (version == CoreVersion) {
			t.Fatalf("Core %d current=%t err=%v", version, current, err)
		}
		snapshot.CoreShape.Digest = coreCatalogs[version-1].Digest
		if current, err := snapshot.ValidateCoreUp(); err == nil || current {
			t.Fatalf("Core %d accepted its predecessor digest", version)
		}
	}
	if int64(len(coreTables)) != CurrentCoreShape().Tables || CurrentCoreShape().Digest != CoreSchemaDigest {
		t.Fatal("the current shape and registered Core relations disagree")
	}
}

func TestCollaborationMigrationNextForwardSource(t *testing.T) {
	if CoreVersion < 135 {
		t.Fatal("no complete 119–135 source manifest")
	}
	dir := t.TempDir()
	files, err := filepath.Glob("../../migrations/*.up.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range files {
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, filepath.Base(path)), body, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := ValidateCoreSource("file://" + dir); err != nil {
		t.Fatalf("forward-only distribution rejected: %v", err)
	}
	for version := int64(119); version <= 135; version++ {
		path := filepath.Join(dir, fmt.Sprintf("%03d_%s.up.sql", version, coreMigrationSources[version].Name))
		before, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(before, '\n'), 0600); err != nil {
			t.Fatal(err)
		}
		if err := ValidateCoreSource("file://" + dir); err == nil || !strings.Contains(err.Error(), fmt.Sprint(version)) {
			t.Fatalf("changed migration %d accepted or misdiagnosed: %v", version, err)
		}
		if err := os.WriteFile(path, before, 0600); err != nil {
			t.Fatal(err)
		}
	}
}

func nextMigrationFixture(t *testing.T) (string, *pgx.Conn) {
	t.Helper()
	base := os.Getenv("TEST_DATABASE_URL")
	if base == "" {
		t.Skip("TEST_DATABASE_URL is required")
	}
	database := createMigrationTestDatabase(t, base)
	conn, err := pgx.Connect(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return database, conn
}

func TestCollaborationMigrationInspectConnUsesCallerTransaction(t *testing.T) {
	ctx := t.Context()
	if _, err := InspectConn(ctx, nil); err == nil {
		t.Fatal("nil inspection connection accepted")
	}
	database, conn := nextMigrationFixture(t)
	migrateTestDatabaseToVersion(t, database, 118)
	before, err := Inspect(ctx, database)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, "CREATE TABLE public.migration_guard_probe(id integer)"); err != nil {
		t.Fatal(err)
	}
	pending, err := InspectConn(ctx, tx.Conn())
	if err != nil || pending.NonBookkeepingObjects != before.NonBookkeepingObjects+1 {
		t.Fatalf("caller transaction was not inspected: %v", err)
	}
	if _, err := pending.ValidateCoreUp(); err == nil || !strings.Contains(err.Error(), "ownership mismatch") {
		t.Fatalf("uncommitted unknown object accepted: %v", err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if after, err := InspectConn(ctx, conn); err != nil || after != before {
		t.Fatalf("inspection took over the caller connection or persisted changes: %v", err)
	}
}

func TestCollaborationMigrationNextPreflight(t *testing.T) {
	database, conn := nextMigrationFixture(t)
	ctx := t.Context()
	migrateTestDatabaseToVersion(t, database, 118)
	legacy, err := Inspect(ctx, database)
	if err != nil {
		t.Fatal(err)
	}
	if current, err := legacy.ValidateCoreUp(); current || err != nil || legacy.CoreShape.Digest != inboxCatalogDigest {
		t.Fatalf("expected exact upgradeable 118, current=%t err=%v", current, err)
	}
	if err := legacy.ValidateCloudPrerequisites(); err == nil {
		t.Fatal("fresh Cloud accepted a pending 118 upgrade")
	}
	if tag, err := conn.Exec(ctx, legacyDeskHistory); err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("118 desk fixture: %v %v", tag, err)
	}
	legacyState := func() string {
		var value string
		if err := conn.QueryRow(ctx, `SELECT jsonb_build_array(
			(SELECT to_jsonb(a) FROM work_accounts a),
			(SELECT jsonb_build_array(user_id,epoch,subscribed,preference_version) FROM work_inbox_users),
			(SELECT jsonb_build_array(id,user_id,epoch,item_id,term_id,source_id,kind,slot,available_since,snooze_until) FROM work_inbox_entries),
			(SELECT to_jsonb(w) FROM work_mode w),
			(SELECT jsonb_agg(r ORDER BY schema_version) FROM runtime_schema_contracts r))::text`).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	list := func() []string {
		var tables []string
		if err := conn.QueryRow(ctx, `SELECT ARRAY(SELECT tablename::text FROM pg_catalog.pg_tables
			WHERE schemaname='public' AND tablename <> 'schema_migrations' ORDER BY 1)`).Scan(&tables); err != nil {
			t.Fatal(err)
		}
		return tables
	}
	before, previous := legacyState(), list()
	for version := int64(119); version <= 135; version++ {
		migrateTestDatabaseToVersion(t, database, uint(version))
		after := list()
		var added []string
		for _, table := range after {
			if !slices.Contains(previous, table) {
				added = append(added, table)
			}
		}
		if len(added) == 0 || len(after) != len(previous)+len(added) || before != legacyState() {
			t.Fatalf("Core %d missing new relations or changed legacy data", version)
		}
		for first, check := range map[int64]string{
			122: `SELECT count(*)=1 FROM work_inbox_entries e JOIN work_desk_occurrences o
				ON e.id=o.legacy_id AND e.user_id=o.user_id AND e.epoch=o.epoch
				JOIN work_desk_changes c USING(action_ref) WHERE o.from_history AND o.ended_at IS NULL AND c.event='bootstrap'`,
			123: "SELECT count(*)=1 FROM work_inbox_entries WHERE preference_policy=1 AND requested_until IS NULL",
			124: `SELECT count(*)=1 FROM work_terms t JOIN work_handover_fences f USING(user_id,epoch)
				WHERE t.ended_at IS NULL AND f.generation=1`,
		} {
			if version >= first {
				var kept bool
				if err := conn.QueryRow(ctx, check).Scan(&kept); err != nil || !kept {
					t.Fatalf("Core %d failed to preserve the %d backfill: %v", version, first, err)
				}
			}
		}
		previous = after
		snapshot, err := Inspect(ctx, database)
		if err != nil {
			t.Fatal(err)
		}
		if current, err := snapshot.ValidateCoreUp(); err != nil || current != (version == CoreVersion) {
			t.Fatalf("Core %d current=%t err=%v", version, current, err)
		}
		table := pgx.Identifier{"public", added[0]}.Sanitize()
		var column string
		if err := conn.QueryRow(ctx, `SELECT attname FROM pg_catalog.pg_attribute WHERE attrelid=$1::regclass
			AND attnum>0 AND NOT attisdropped ORDER BY attnum LIMIT 1`, table).Scan(&column); err != nil {
			t.Fatal(err)
		}
		name := pgx.Identifier{column}.Sanitize()
		for _, change := range []struct{ corrupt, restore string }{
			{"ALTER TABLE " + table + " RENAME COLUMN " + name + " TO migration_test_changed", "ALTER TABLE " + table + " RENAME COLUMN migration_test_changed TO " + name},
			{"ALTER TABLE " + table + " RENAME TO migration_test_missing", "ALTER TABLE public.migration_test_missing RENAME TO " + pgx.Identifier{added[0]}.Sanitize()},
		} {
			if _, err := conn.Exec(ctx, change.corrupt); err != nil {
				t.Fatal(err)
			}
			drift, err := Inspect(ctx, database)
			if err != nil {
				var pgErr *pgconn.PgError
				if !errors.As(err, &pgErr) || (pgErr.Code != "42703" && pgErr.Code != "42P01") {
					t.Fatalf("Core %d unrelated inspection failure for %s: %v", version, table, err)
				}
			} else {
				if current, err := drift.ValidateCoreUp(); current || err == nil || !strings.Contains(err.Error(), "fingerprint mismatch") {
					t.Fatalf("Core %d accepted or misdiagnosed changed %s: %v", version, table, err)
				}
				if err := drift.ValidateCloudPrerequisites(); err == nil || !strings.Contains(err.Error(), "fingerprint mismatch") {
					t.Fatalf("Cloud accepted or misdiagnosed changed Core %d: %v", version, err)
				}
			}
			if _, err := conn.Exec(ctx, change.restore); err != nil {
				t.Fatal(err)
			}
			if restored, err := Inspect(ctx, database); err != nil || restored != snapshot {
				t.Fatalf("restoring Core %d did not restore the exact catalog: %v", version, err)
			}
		}
		t.Logf("preflight v%d preserved 118 data, added=%d, missing and changed %s rejected", version, len(added), table)
	}
}

var occupiedDownCases = []struct {
	version int64
	code    string
	mutate  string
	verify  string
}{
	{118, "P0001", "UPDATE work_inbox_state SET generation=2 WHERE singleton", "SELECT generation=2 FROM work_inbox_state WHERE singleton"},
	{119, "P0001", "UPDATE work_next_control SET initialized=true WHERE singleton", "SELECT initialized FROM work_next_control WHERE singleton"},
	{119, "P0001", `INSERT INTO work_next_metric_windows(deployment,incarnation,source,profile,build_sha256,inputs_sha256,rules_sha256,ends_at)
		SELECT deployment,incarnation,'engineering','team',repeat('a',64),repeat('b',64),repeat('c',64),clock_timestamp()+interval '1 hour' FROM work_mode`,
		"SELECT count(*)=1 FROM work_next_metric_windows WHERE source='engineering'"},
	{119, "55000", `UPDATE work_mode SET ready=true WHERE singleton;
		INSERT INTO work_next_admin_changes(case_ref,deployment,incarnation,mode_epoch,action,feature,scope_digest,from_generation,
			generation,previous,current_value,reviewer_digest,statement_sha256,record_sha256)
		SELECT gen_random_uuid(),deployment,incarnation,mode_epoch,'next-mode','desk',repeat('a',43),1,2,
			'disabled','on',repeat('b',43),repeat('c',64),repeat('d',64) FROM work_mode WHERE singleton`,
		"SELECT count(*)=1 FROM work_next_admin_changes WHERE feature='desk'"},
	{120, "P0001", occupiedRuntime + `
		INSERT INTO work_sessions(owner_id,owner_epoch,agent_id,root_context_id,reserved,title)
		SELECT user_id,1,agent_id,'work-'||gen_random_uuid()::text,true,'Artifact' FROM runs;
		INSERT INTO work_session_turns(session_id,run_id,executor_id) SELECT s.id,r.id,r.user_id FROM work_sessions s JOIN runs r USING(agent_id);
		INSERT INTO a2a_context_mappings(run_id,user_id,agent_id,root_context_id,protocol_context_id,protocol_task_id)
		SELECT r.id,r.user_id,r.agent_id,s.root_context_id,s.root_context_id,'task' FROM work_sessions s JOIN runs r USING(agent_id);
		INSERT INTO runtime_artifact_sources(deployment,incarnation,run_id,attempt_id,source_artifact_id,name,mode)
		SELECT deployment,incarnation,id,active_attempt_id,'sample','Report','stream_only' FROM work_mode CROSS JOIN runs`,
		"SELECT count(*)=1 FROM runtime_artifact_sources WHERE source_artifact_id='sample'"},
	{121, "55000", occupiedRuntime + `
		INSERT INTO interaction_policies(agent_id,owner_id,version,enabled,rules,required_features)
		SELECT id,creator_id,1,true,'{"owner":{"question":true},"invited":{},"public":{}}',
			ARRAY['interaction.v1','interaction.question.v1'] FROM agents;
		INSERT INTO run_interaction_policies(run_id,agent_id,owner_id,version,audience,can_wait,rule,required_features)
		SELECT r.id,r.agent_id,p.owner_id,p.version,'owner',true,p.rules->'owner',p.required_features FROM runs r JOIN interaction_policies p USING(agent_id);
		INSERT INTO interaction_attempt_policies(attempt_id,run_id,version) SELECT active_attempt_id,id,1 FROM runs;
		INSERT INTO interaction_requests(run_id,attempt_id,fencing_token,request_id,policy_version,node_id,kind,tool,environment,actor_id,args_binding,body,deadline)
		SELECT id,active_attempt_id,1,gen_random_uuid(),1,runtime_node_id,'question','ask_user','sandbox',user_id,repeat('a',64),
			'{"kind":"question","tool":"ask_user","environment":"sandbox"}',now()+interval '1 minute' FROM runs;
		UPDATE interaction_requests SET status='answered',decision='answer',answer='yes',answered_by=actor_id,answered_at=clock_timestamp()`,
		"SELECT count(*)=1 FROM interaction_receipts WHERE decision='responded' AND ack_state='pending'"},
	{122, "55000", legacyDeskHistory, "SELECT count(*)=1 FROM work_desk_occurrences WHERE ended_at IS NULL"},
	{123, "55000", "UPDATE work_preference_policy SET version=2 WHERE singleton", "SELECT version=2 FROM work_preference_policy WHERE singleton"},
	{124, "55000", legacyDeskHistory, "SELECT count(*)=1 FROM work_handover_fences WHERE epoch=1"},
	{125, "55000", `INSERT INTO work_check_links(deployment,actor,epoch,incarnation,provider_ref,intent_id,site,state_digest,generation,expires_at)
		VALUES(gen_random_uuid(),gen_random_uuid(),1,1,gen_random_uuid(),gen_random_uuid(),'synthetic','unused',1,clock_timestamp()+interval '1 minute')`,
		"SELECT count(*)=1 FROM work_check_links WHERE site='synthetic'"},
	{126, "55000", "INSERT INTO work_regression_custody(business_key,provider_ref,authority_ref) VALUES(gen_random_uuid()::text,gen_random_uuid(),'synthetic')",
		"SELECT count(*)=1 FROM work_regression_custody WHERE authority_ref='synthetic'"},
	{127, "P0001", "INSERT INTO work_proof_guards(scope_id) VALUES ('external:synthetic')", "SELECT count(*)=1 FROM work_proof_guards WHERE scope_id='external:synthetic'"},
	{128, "55000", "UPDATE work_source_policy SET allowed=true WHERE singleton", "SELECT allowed FROM work_source_policy WHERE singleton"},
	{129, "P0001", nativePrincipals + nativeEnrollment, "SELECT count(*)=1 FROM runtime_native_bindings WHERE NOT enabled AND generation=1"},
	{129, "P0001", scopedSession, "SELECT count(*)=1 FROM work_session_scopes WHERE generation=1 AND state='gathering'"},
	{130, "P0001", scopedSession + `;
		INSERT INTO users(email,password_hash,display_name) VALUES ('member@example.invalid','fixture','Member');
		INSERT INTO work_session_members(session_id,role,invite_epoch,token_digest,created_at,expires_at)
		SELECT session_id,'proposer',1,'migration-invite',now(),now()+interval '1 hour' FROM work_session_scopes;
		UPDATE work_session_members SET status='applied',version=2,user_id=a.user_id,epoch=a.epoch,applied_at=now(),
			token_digest=NULL,check_code='123456' FROM work_accounts a JOIN users u ON u.id=a.user_id WHERE status='invited' AND u.email='member@example.invalid';
		UPDATE work_session_members SET status='active',version=3,check_code=NULL,confirmed_at=now() WHERE status='applied';
		UPDATE work_session_scopes SET state='sealed' WHERE state='gathering';
		INSERT INTO work_proposal_uploads(session_id,member_id,user_id,epoch,generation,media_type,size_bytes,digest,created_at,expires_at)
		SELECT m.session_id,m.id,m.user_id,m.epoch,x.generation,'text/plain',1,repeat('a',64),now(),now()+interval '10 minutes'
		FROM work_session_members m JOIN work_session_scopes x USING(session_id) WHERE m.status='active'`,
		`SELECT count(*)=1 FROM work_proposal_uploads u JOIN work_material_uses m USING(upload_id)
			WHERE u.state='uploading' AND m.charged_bytes=1 AND m.released_at IS NULL`},
	{131, "55000", legacyDeskHistory + `;
		UPDATE work_mode SET ready=true,mode='on',extensions='{"parts":"on"}' WHERE singleton;
		INSERT INTO users(email,password_hash,display_name)
		VALUES ('lead@example.invalid','fixture','L'),('reviewer@example.invalid','fixture','R1');
		INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq)
		SELECT i.id,u.display_name,u.id,a.epoch,u.display_name,u.display_name,1 FROM work_items i
		CROSS JOIN users u JOIN work_accounts a ON a.user_id=u.id WHERE u.display_name IN ('L','R1');
		UPDATE work_items SET state='review',next_version=2 WHERE item_code='v6-desk-migration';
		INSERT INTO work_deliveries(item_id,version,lead_term,receipt_ref,findings)
		SELECT item_id,1,id,'desk-receipt','[{"criterion_id":"required","evidence":"sample"}]' FROM work_terms WHERE slot='L';
		INSERT INTO work_recipients(item_id,delivery_id,term_id,slot,person_ref)
		SELECT d.item_id,d.id,t.id,t.slot,t.person_ref FROM work_deliveries d JOIN work_terms t ON t.item_id=d.item_id;
		INSERT INTO work_reviews(item_id,delivery_id,lead_term,reviewer_term,review_mode,status)
		SELECT d.item_id,d.id,d.lead_term,t.id,'single','pending' FROM work_deliveries d JOIN work_terms t ON t.item_id=d.item_id AND t.slot='R1';
		INSERT INTO work_comments(item_id,delivery_id,criterion_id,author_term,body)
		SELECT item_id,delivery_id,'required',reviewer_term,'Review sample' FROM work_reviews;
		INSERT INTO work_review_anchors(id,deployment,item_id,source_delivery_id,comment_id,criterion_id,source_revision,basis_comment_rev,
			rule_version,acting_term,actor_epoch,start_cp,end_cp,comparison,created_at)
		SELECT gen_random_uuid(),m.deployment,c.item_id,c.delivery_id,c.id,c.criterion_id,1,c.version,
			'lf-nfc-u17-v1',c.author_term,1,0,1,repeat('a',43),clock_timestamp() FROM work_comments c CROSS JOIN work_mode m`,
		"SELECT count(*)=1 FROM work_review_anchors WHERE criterion_id='required'"},
	{132, "P0001", `INSERT INTO users(email,password_hash,display_name) VALUES ('down@example.invalid','fixture','Retained login');
		INSERT INTO web_login_instances(user_id,user_epoch,token_version,deployment,incarnation,site,issued_at,absolute_end)
		SELECT u.id,a.epoch,u.token_version,m.deployment,m.incarnation,'https://example.invalid',now(),now()+interval '1 hour'
		FROM users u JOIN work_accounts a ON a.user_id=u.id CROSS JOIN work_mode m WHERE u.email='down@example.invalid'`,
		"SELECT count(*)=1 FROM web_login_instances WHERE state='active'"},
	{133, "P0001", `INSERT INTO work_device_authority(deployment,credential_generation,key_digest)
		SELECT deployment,1,repeat('d',43) FROM work_mode WHERE singleton`,
		"SELECT count(*)=1 FROM work_device_authority WHERE credential_generation=1"},
	{134, "55000", "INSERT INTO runtime_delegation_policy(deployment_id) VALUES ('test-batch')", "SELECT count(*)=1 FROM runtime_delegation_policy WHERE deployment_id='test-batch'"},
	{135, "55000", "INSERT INTO runtime_delegation_policy(deployment_id) VALUES ('test-batch'); INSERT INTO runtime_delegation_queue(deployment_id) VALUES ('test-batch')",
		"SELECT count(*)=1 FROM runtime_delegation_queue WHERE deployment_id='test-batch'"},
}

func TestCollaborationMigrationNextOccupiedDown(t *testing.T) {
	for _, fixture := range occupiedDownCases {
		t.Run(fmt.Sprintf("version-%03d", fixture.version), func(t *testing.T) {
			source, ok := coreMigrationSources[fixture.version]
			if !ok || source.Name == "" {
				t.Fatalf("Core %d has no registered migration", fixture.version)
			}
			database, conn := nextMigrationFixture(t)
			migrateTestDatabaseToVersion(t, database, uint(fixture.version))
			ctx := t.Context()
			if tag, err := conn.Exec(ctx, fixture.mutate); err != nil || tag.RowsAffected() != 1 {
				t.Fatalf("fixture did not change one live row: %v %v", tag, err)
			}
			before, err := Inspect(ctx, database)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := before.ValidateCoreUp(); err != nil || before.Core.Version != fixture.version {
				t.Fatalf("expected intact Core %d before occupied rollback: %v", fixture.version, err)
			}
			file := fmt.Sprintf("%03d_%s.down.sql", fixture.version, source.Name)
			err = applyMigrationFileErr(ctx, conn, file)
			var pgErr *pgconn.PgError
			if !errors.As(err, &pgErr) || pgErr.Code != fixture.code {
				t.Fatalf("expected intentional nonempty rollback refusal %s, got %v", fixture.code, err)
			}
			var kept bool
			if err := conn.QueryRow(ctx, fixture.verify).Scan(&kept); err != nil || !kept {
				t.Fatalf("lost guarded data: %v", err)
			}
			if after, err := Inspect(ctx, database); err != nil || after != before {
				t.Fatalf("refused rollback changed catalog: %v", err)
			}
		})
	}
}

func TestCollaborationMigrationNextSeeds(t *testing.T) {
	database, conn := nextMigrationFixture(t)
	ctx := t.Context()
	migrateTestDatabaseToCurrent(t, database)
	var disabled bool
	if err := conn.QueryRow(ctx, `SELECT count(*)=10 AND bool_and(mode='disabled' AND generation>0)
		AND (SELECT NOT initialized AND NOT all_users AND NOT synthetic FROM work_next_control WHERE singleton)
		FROM work_next_policies`).Scan(&disabled); err != nil || !disabled {
		t.Fatalf("new collaboration features not initially disabled: %v", err)
	}
	for _, table := range []string{"work_next_control", "work_next_policies", "interaction_receipt_control", "work_preference_policy", "work_source_policy"} {
		t.Run(table, func(t *testing.T) {
			tx, err := conn.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(context.Background())
			if _, err := tx.Exec(ctx, "TRUNCATE "+pgx.Identifier{"public", table}.Sanitize()+" CASCADE"); err != nil {
				t.Fatal(err)
			}
			snapshot, err := InspectConn(ctx, tx.Conn())
			if err != nil {
				t.Fatal(err)
			}
			if current, err := snapshot.ValidateCoreUp(); err == nil || current || !strings.Contains(err.Error(), "fingerprint mismatch") {
				t.Fatalf("missing %s seed accepted or misdiagnosed: %v", table, err)
			}
			if err := snapshot.ValidateCloudPrerequisites(); err == nil {
				t.Fatalf("Cloud accepted missing %s seed", table)
			}
			verifier, err := os.ReadFile("../../migrations/086_current_schema_init_verify.sql")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := tx.Exec(ctx, string(verifier)); err == nil || !strings.Contains(err.Error(), "collaboration seed") {
				t.Fatalf("standalone verifier missed %s seed: %v", table, err)
			}
		})
	}
}

func TestCollaborationMigrationNextReceiptDeployment(t *testing.T) {
	database, conn := nextMigrationFixture(t)
	migrateTestDatabaseToVersion(t, database, 121)
	ctx := t.Context()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	if _, err := tx.Exec(ctx, `TRUNCATE public.interaction_receipt_control CASCADE;
		INSERT INTO public.interaction_receipt_control(deployment) VALUES(gen_random_uuid())`); err != nil {
		t.Fatal(err)
	}
	shape := SchemaShape{}
	if err := inspectNextSeeds(ctx, conn, &shape, 121); err != nil || shape.InvalidNextSeeds != 1 {
		t.Fatalf("wrong receipt deployment accepted: invalid=%d err=%v", shape.InvalidNextSeeds, err)
	}
}

func TestCollaborationMigrationNextPrivateTables(t *testing.T) {
	database, conn := nextMigrationFixture(t)
	ctx := t.Context()
	migrateTestDatabaseToCurrent(t, database)
	tables := []string{}
	for _, row := range nextMigrations {
		tables = append(tables, row.tables...)
	}
	if len(tables) == 0 || int64(len(tables)) != CurrentCoreShape().Tables-coreCatalogs[118].Tables {
		t.Fatalf("new private tables not fully registered: %d", len(tables))
	}
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	role := fmt.Sprintf("ol_v6_writer_%d", conn.PgConn().PID())
	identifier := pgx.Identifier{role}.Sanitize()
	for _, query := range []string{
		"CREATE ROLE " + identifier + " NOLOGIN",
		"GRANT USAGE ON SCHEMA public TO " + identifier,
		"GRANT SELECT,INSERT,UPDATE,DELETE ON public.users TO " + identifier,
		"GRANT SELECT,UPDATE(singleton) ON public.registry_projection_settings TO " + identifier,
		"GRANT SELECT ON public.skill_packages,public.agents TO " + identifier,
	} {
		if _, err := tx.Exec(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	visible := func() []string {
		t.Helper()
		var found int
		var granted []string
		if err := tx.QueryRow(ctx, `
			SELECT count(*), COALESCE(array_agg(c.relname::text ORDER BY c.relname) FILTER (
				WHERE has_table_privilege($1,c.oid,'SELECT,INSERT,UPDATE,DELETE,TRUNCATE,REFERENCES,TRIGGER')
				OR has_any_column_privilege($1,c.oid,'SELECT,INSERT,UPDATE,REFERENCES')), ARRAY[]::text[])
			FROM pg_catalog.pg_class c WHERE c.relnamespace='public'::regnamespace
			AND c.relkind='r' AND c.relname=ANY($2::text[])`, role, tables).Scan(&found, &granted); err != nil {
			t.Fatal(err)
		}
		if found != len(tables) {
			t.Fatalf("expected %d distinct private tables, found %d", len(tables), found)
		}
		return granted
	}
	if granted := visible(); len(granted) != 0 {
		t.Fatalf("shared account writer can access private tables %v", granted)
	}
	if _, err := tx.Exec(ctx, "GRANT SELECT(feature) ON public.work_next_policies TO "+identifier); err != nil {
		t.Fatal(err)
	}
	if granted := visible(); !slices.Equal(granted, []string{"work_next_policies"}) {
		t.Fatalf("column grant was not detected: %v", granted)
	}
}
