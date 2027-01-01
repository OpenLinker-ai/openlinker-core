package collaboration

import (
	"bytes"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/agent"
	"github.com/OpenLinker-ai/openlinker-core/pkg/agentgrant"
	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestNextHandoverInviteGrantStopIndependentHTTP(t *testing.T) {
	for _, interrupted := range []bool{false, true} {
		t.Run(map[bool]string{true: "interrupted", false: "completed"}[interrupted], func(t *testing.T) {
			d := newConfiguredDeskProbe(t, nil, map[string]string{"AGENT_SHARING_MODE": "on"})
			require.Equal(t, "on", d.cfg.AgentSharingMode)
			owner, member, worker, grant := id(), id(), id(), id()
			for _, user := range []string{owner, member} {
				d.exec("INSERT INTO users(id,email,display_name,password_hash,is_creator,creator_verified) VALUES($1,$2,'test','synthetic',true,true)", user, user+"@example.invalid")
				d.users[user] = user
				var err error
				d.tokens[user], err = auth.GenerateTokenWithVersion(user, d.cfg.JWTSecret, time.Hour, 0)
				require.NoError(t, err)
			}
			d.exec(`INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents,tags,lifecycle_status,visibility,certification_status)
 VALUES($1,$2,$3,'Desk owner','synthetic','https://example.invalid',0,'{}','active','private','unreviewed')`, worker, owner, "desk-"+worker[:12])
			d.exec("INSERT INTO agent_owner_settings(agent_id,invitations_enabled,risks_confirmed_by,risks_confirmed_at) VALUES($1,true,$2,clock_timestamp())", worker, owner)
			d.exec(`INSERT INTO collaboration_grants(id,resource_id,owner_id,grantee_id,role,status,version,short_code,applied_at)
 VALUES($1,$2,$3,$4,'caller','pending',2,'604812',clock_timestamp())`, grant, worker, owner, member)
			rt := runtime.NewService(d.p, d.cfg)
			api := echo.New()
			verify := auth.JWTMiddlewareWithUserStatus(d.cfg.JWTSecret, auth.NewDBUserStatusChecker(d.p))
			agentgrant.NewHandler(d.p, d.cfg, rt).Register(api.Group("/api/v1"), verify)
			agent.NewHandler(agent.NewService(d.p, d.cfg), d.cfg).RegisterOwnerSettings(api.Group("/api/v1"), verify)
			change := func(method, path string, body M) M {
				t.Helper()
				req := httptest.NewRequest(method, "/api/v1/creator/agents/"+worker+path, bytes.NewReader(canonical(body)))
				req.Header.Set("Authorization", "Bearer "+d.tokens[owner])
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				api.ServeHTTP(rec, req)
				require.Equal(t, 200, rec.Code, rec.Body.String())
				var result M
				require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
				return result
			}
			has := func(who, kind string) bool {
				for _, row := range list(d.read(who, "/handover"), "items") {
					if str(row.(M), "kind") == kind {
						return true
					}
				}
				return false
			}
			setting := d.responsibility(owner, "agent_invitations")
			require.Equal(t, worker, obj(setting, "target")["agent_id"])
			require.False(t, has(member, "agent_invitations"))
			pending := d.action(owner, "mine", "access_application")
			require.Contains(t, pending["allowed_actions"], "grant.confirm")
			require.Contains(t, pending["allowed_actions"], "grant.decline")
			require.NotContains(t, string(canonical(pending)), "604812")
			route := "/collaborators/" + grant + "/"
			require.Equal(t, "active", change("POST", route+"confirm", M{"version": 2})["status"])
			d.read(owner, "/desk/actions/"+str(pending, "action_ref"), 404)
			active := d.responsibility(owner, "grant_active")
			d.responsibility(member, "access_membership")
			root, child := id(), id()
			err := pgx.BeginFunc(t.Context(), d.p, func(tx pgx.Tx) error {
				proof := string(canonical(M{"run_id": root, "basis": "grant", "grant_id": grant, "grant_version": 3}))
				if _, err := tx.Exec(t.Context(), "SELECT set_config('openlinker.run_creation',$1,true)", proof); err != nil {
					return err
				}
				for _, key := range []string{root, child} {
					if _, err := tx.Exec(t.Context(), `INSERT INTO runs(id,user_id,agent_id,input,cost_cents,platform_fee_cents,creator_revenue_cents,source,connection_mode_snapshot,idempotency_key_hash,idempotency_fingerprint,dispatch_deadline_at,run_deadline_at)
 VALUES($1,$2,$3,'{}',0,0,0,'web','runtime',sha256($4),sha256($4),now()+interval '5 minutes',now()+interval '10 minutes')`, key, member, worker, []byte(key)); err != nil {
						return err
					}
				}
				_, err := tx.Exec(t.Context(), "INSERT INTO run_delegations(child_run_id,parent_run_id,caller_agent_id,reason) VALUES($1,$2,$3,'test')", child, root, worker)
				return err
			})
			require.NoError(t, err)
			require.Equal(t, false, change("PUT", "/owner-settings", M{"invitations_enabled": false})["invitations_enabled"])
			require.False(t, has(owner, "agent_invitations"))
			require.Equal(t, active["action_ref"], d.responsibility(owner, "grant_active")["action_ref"])
			require.Equal(t, 2, d.count("SELECT count(*) FROM runs WHERE id IN($1,$2) AND status='running'", root, child))
			if interrupted {
				d.exec("UPDATE collaboration_grants SET status='revoked',version=version+1,revoked_by=owner_id,revoked_at=clock_timestamp() WHERE id=$1", grant)
				unresolved := d.responsibility(owner, "grant_stop")
				require.Equal(t, "unknown", unresolved["disposition"])
				require.False(t, has(member, "grant_stop"))
				require.NotContains(t, string(canonical(unresolved)), child)
				require.NoError(t, pgx.BeginFunc(t.Context(), d.p, func(tx pgx.Tx) error {
					return rt.CancelGrantRuns(t.Context(), tx, uuid.MustParse(owner), uuid.MustParse(grant))
				}))
			} else {
				require.Equal(t, "revoked", change("POST", route+"revoke", M{"version": 3})["status"])
			}
			require.Equal(t, 2, d.count("SELECT count(*) FROM runs WHERE id IN($1,$2) AND status='canceled'", root, child))
			require.False(t, has(owner, "grant_active"))
			require.False(t, has(owner, "grant_stop"))
			require.False(t, has(member, "access_membership"))
		})
	}
}
