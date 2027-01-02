package migrationinit

import (
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

const nativePrincipals = `
 INSERT INTO users(id,email,display_name,password_hash,is_creator) VALUES
 ('41000000-0000-4000-8000-000000000001','nativeone@example.invalid','Owner','fixture',true),
 ('41000000-0000-4000-8000-000000000002','nativetwo@example.invalid','Other','fixture',true);
 INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,connection_mode,price_per_call_cents)
 SELECT ('42000000-0000-4000-8000-00000000000' || i)::uuid,'41000000-0000-4000-8000-000000000001','native-'||i,
 'Agent','Synthetic','openlinker-runtime://native-'||i,'runtime',0 FROM generate_series(1,2) i;`
const nativeEnrollment = `INSERT INTO runtime_native_bindings(agent_id,operator_id,native_binding)
 SELECT id,creator_id,'native_binding.v1.'||repeat('a',64) FROM agents WHERE slug='native-2'`
const nativeTarget = `INSERT INTO runtime_delegation_targets(deployment_id,parent_agent_id,target_agent_id,operator_id,readonly_verified,native_generation)
 SELECT 'native-fixture',p.id,t.id,t.creator_id,true,1 FROM agents p CROSS JOIN agents t WHERE p.slug='native-1' AND t.slug='native-2'`

func TestCollaborationMigrationNativeQualification(t *testing.T) {
	database, conn := nextMigrationFixture(t)
	migrateTestDatabaseToCurrent(t, database)
	ctx := t.Context()
	exec := func(q string) {
		t.Helper()
		if _, err := conn.Exec(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	reject := func(q string) {
		t.Helper()
		_, err := conn.Exec(ctx, q)
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != "23514" {
			t.Fatalf("expected check violation, got %v", err)
		}
	}
	check := func(q string) {
		t.Helper()
		var valid bool
		if err := conn.QueryRow(ctx, q).Scan(&valid); err != nil || !valid {
			t.Fatalf("native qualification not satisfied: %v", err)
		}
	}
	exec(nativePrincipals)
	exec("INSERT INTO runtime_delegation_policy(deployment_id) VALUES('native-fixture')")
	reject(`INSERT INTO runtime_native_bindings(agent_id,operator_id,native_binding)
  SELECT id,'41000000-0000-4000-8000-000000000002','native_binding.v1.'||repeat('a',64) FROM agents WHERE slug='native-2'`)
	reject(`INSERT INTO runtime_native_bindings(agent_id,operator_id,native_binding,generation)
  SELECT id,creator_id,'native_binding.v1.'||repeat('a',64),2 FROM agents WHERE slug='native-2'`)
	exec(nativeEnrollment)
	check("SELECT NOT enabled AND generation=1 FROM runtime_native_bindings")
	reject("DELETE FROM runtime_native_bindings")
	reject("UPDATE runtime_native_bindings SET generation=3")
	reject("UPDATE runtime_native_bindings SET operator_id='41000000-0000-4000-8000-000000000002'")
	reject("UPDATE runtime_native_bindings SET agent_id=(SELECT id FROM agents WHERE slug='native-1')")
	reject("UPDATE runtime_native_bindings SET native_binding='native_binding.v1.'||repeat('0',64)")
	reject("UPDATE runtime_native_bindings SET native_binding='native_binding.v1.'||repeat('C',64)")
	reject(nativeTarget)
	exec("UPDATE runtime_native_bindings SET enabled=true")
	exec("UPDATE runtime_native_bindings SET enabled=true")
	check("SELECT enabled AND generation=2 FROM runtime_native_bindings")
	reject(nativeTarget)
	exec(`INSERT INTO runtime_delegation_targets(deployment_id,parent_agent_id,target_agent_id,operator_id,readonly_verified,native_generation)
 SELECT 'native-fixture',p.id,t.id,t.creator_id,true,b.generation FROM agents p CROSS JOIN agents t JOIN runtime_native_bindings b ON b.agent_id=t.id WHERE p.slug='native-1' AND t.slug='native-2'`)
	reject("UPDATE runtime_delegation_targets SET native_generation=NULL")
	exec("UPDATE runtime_native_bindings SET native_binding='native_binding.v1.'||repeat('b',64)")
	exec("UPDATE runtime_native_bindings SET native_binding='native_binding.v1.'||repeat('a',64)")
	check("SELECT b.generation=4 AND t.native_generation=2 FROM runtime_native_bindings b JOIN runtime_delegation_targets t ON t.target_agent_id=b.agent_id")
	reject("UPDATE runtime_delegation_targets SET readonly_verified=true")
	exec("UPDATE runtime_delegation_targets SET native_generation=4")
	exec("UPDATE runtime_native_bindings SET enabled=false")
	exec("UPDATE runtime_delegation_targets SET readonly_verified=false")
	check(`WITH b AS (SELECT native_binding AS v FROM runtime_native_bindings)
 SELECT runtime_native_matches(ARRAY[v,'extra','native_isolation.v1'],v) IS TRUE
 AND runtime_native_matches(ARRAY[v,NULL,'native_isolation.v1'],v) IS FALSE
 AND runtime_native_matches(NULL,v) IS FALSE
 AND runtime_native_matches(ARRAY[v,'native_isolation.v1'],NULL) IS FALSE
 AND runtime_native_matches(ARRAY[[v,'native_isolation.v1']],v) IS FALSE
 AND runtime_native_matches(ARRAY[v,'native_isolation.v1','Native_Binding.v1.x'],v) IS FALSE
 AND runtime_native_matches(ARRAY[v,'native_isolation.v1','native_binding'],v) IS FALSE
 AND runtime_native_matches(ARRAY[v,'native_isolation.v1','native_isolation.v2'],v) IS FALSE
 AND runtime_native_matches(ARRAY[v,'native_isolation.v1',v],v) IS FALSE FROM b`)
	check(`WITH b AS (SELECT native_binding AS v FROM runtime_native_bindings)
 SELECT bool_and(runtime_native_matches(ARRAY[v,'native_isolation.v1',chr(n)||'Native_Isolation.v1'],v) IS FALSE
 AND runtime_native_matches(ARRAY[v,'native_isolation.v1',chr(n)||'NATIVE_BINDING.V2.'||repeat('f',64)],v) IS FALSE
 AND runtime_native_matches(ARRAY[v,'native_isolation.v1','nat'||chr(304)||'ve_binding'],v) IS FALSE
 AND runtime_native_matches(ARRAY[v,'native_isolation.v1','native-extra.v1'],v) IS TRUE)
 FROM b CROSS JOIN unnest(ARRAY[9,10,11,12,13,32,133,160,5760,8192,8193,8194,8195,8196,8197,8198,8199,8200,8201,8202,8232,8233,8239,8287,12288]) z(n)`)
}
