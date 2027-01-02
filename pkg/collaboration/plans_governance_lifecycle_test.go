package collaboration

import (
	"bytes"
	"context"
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
	"github.com/OpenLinker-ai/openlinker-core/pkg/credential"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/usertoken"
)

type planTimeTx struct {
	pgx.Tx
	at time.Time
}

func (tx planTimeTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	if sql == "SELECT clock_timestamp()" && len(args) == 0 {
		return tx.Tx.QueryRow(ctx, "SELECT $1::timestamptz", tx.at)
	}
	return tx.Tx.QueryRow(ctx, sql, args...)
}

func (tx planTimeTx) Begin(ctx context.Context) (pgx.Tx, error) {
	nested, err := tx.Tx.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return planTimeTx{Tx: nested, at: tx.at}, nil
}

func TestPlansGovernanceTimerAtRuleEdit(t *testing.T) {
	for _, tc := range []struct {
		edit, arrival, status, reason string
	}{
		{"08:55", "09:10", "ignored", "unmapped"},
		{"09:00", "09:10", "ignored", "unmapped"},
		{"09:05", "09:10", "committed", ""},
		{"09:05", "09:15", "ignored", "missed"},
	} {
		t.Run(tc.edit+"-"+tc.arrival, func(t *testing.T) {
			f := plansSetup(t)
			f.zone, f.clock, f.key = "UTC", "09:00", f.when.UTC().Format(time.DateOnly)
			at := func(clock string) time.Time {
				t.Helper()
				stamp, err := time.Parse("2006-01-02T15:04", f.key+"T"+clock)
				require.NoError(t, err)
				return stamp
			}
			during := func(clock string, fn func(*command) (M, error)) func(*command) (M, error) {
				return func(c *command) (M, error) {
					c.now = at(clock)
					c.tx = planTimeTx{Tx: c.tx, at: c.now}
					return fn(c)
				}
			}
			created := f.ok(f.owner, "plan.create", "", M{}, f.draft("原稿"), during("08:00", planWrite))
			pid := str(created, "plan_id")
			target := M{"plan_id": pid}
			updated := f.draft("新版")
			obj(updated, "rule")["local_time"] = "10:00"
			edited := f.ok(f.owner, "plan.edit", "A1", target, M{"name": "新版", "rule": updated["rule"]}, during(tc.edit, planWrite))
			require.Equal(t, "A2", edited["revision"])
			require.Equal(t, "1", f.value(`SELECT count(*)::text FROM work_plan_rules a JOIN work_plan_rules b ON a.plan_id=b.plan_id
                WHERE a.plan_id=$1 AND a.version=1 AND b.version=2 AND a.effective_to=$2 AND b.effective_from=$2
                AND a.local_time='09:00' AND b.local_time='10:00' AND b.effective_to IS NULL`, pid, at(tc.edit)))
			if tc.edit != "09:05" {
				require.Equal(t, "0", f.value("SELECT count(*)::text FROM work_plan_jobs WHERE plan_id=$1", pid))
				f.exec(`INSERT INTO work_plan_jobs(plan_id,source,rule_version,period_key,planned_at,local_time,utc_offset,due_at,created_at,next_try)
                    VALUES ($1,'timer',1,$2,$3,$4,0,$3,$5,$5)`, pid, f.key, at("09:00"), f.key+"T09:00", at(tc.arrival))
			}
			process := func(version int, planned, clock, status, reason string) {
				t.Helper()
				job := f.value(`SELECT id::text FROM work_plan_jobs WHERE plan_id=$1 AND source='timer' AND rule_version=$2
                    AND period_key=$3 AND planned_at=$4 AND due_at=$4 AND local_time=$5 AND utc_offset=0
                    AND status='received' AND processed_at IS NULL`, pid, version, f.key, at(planned), f.key+"T"+planned)
				f.ok("", "", "", nil, nil, during(clock, func(c *command) (M, error) { return nil, planProcess(c, job) }))
				require.Equal(t, "1", f.value(`SELECT count(*)::text FROM work_plan_jobs
                    WHERE id=$1 AND status=$2 AND reason=$3 AND processed_at=$4 AND rule_version=$5`, job, status, reason, at(clock), version))
			}
			verify := func(version int, clock, title string) string {
				t.Helper()
				row := f.period(pid)
				require.Equal(t, "created", row["status"])
				require.Equal(t, "timer", row["source"])
				require.Equal(t, []any{"timer"}, row["sources"])
				require.EqualValues(t, version, row["rule_version"])
				require.Equal(t, at(clock).Format(time.RFC3339), row["chosen_at"])
				item := str(row, "item_id")
				require.NotEmpty(t, item)
				require.Equal(t, "1", f.value(`SELECT count(*)::text FROM work_plan_occurrences o JOIN work_items i ON i.id=o.item_id
                    WHERE o.plan_id=$1 AND o.period_key=$2 AND o.rule_version=$3 AND o.chosen_at=$4 AND o.source='timer'
                    AND o.manual_id IS NULL AND i.id=$5 AND i.owner_id=$6 AND i.state='draft' AND i.brief->>'title'=$7`, pid, f.key, version, at(clock), item, f.owner, title))
				require.Equal(t, "1", f.value("SELECT count(*)::text FROM work_items WHERE owner_id=$1", f.owner))
				return item
			}
			process(1, "09:00", tc.arrival, tc.status, tc.reason)
			var first string
			if tc.status == "committed" {
				first = verify(1, tc.arrival, "原稿")
			} else {
				require.Equal(t, "0", f.value("SELECT count(*)::text FROM work_plan_occurrences WHERE plan_id=$1", pid))
				require.Equal(t, "0", f.value("SELECT count(*)::text FROM work_items WHERE owner_id=$1", f.owner))
			}
			f.ok("", "", "", nil, nil, during("10:00", func(c *command) (M, error) { return nil, planSchedule(c, pid) }))
			process(2, "10:00", "10:00", "committed", "")
			if first != "" {
				require.Equal(t, first, verify(1, tc.arrival, "原稿"))
			} else {
				verify(2, "10:00", "新版")
			}
			require.Equal(t, "1", f.value("SELECT count(*)::text FROM work_plan_occurrences WHERE plan_id=$1 AND manual_id IS NULL", pid))
			require.Equal(t, "2", f.value("SELECT count(*)::text FROM work_plan_jobs WHERE plan_id=$1 AND processed_at IS NOT NULL", pid))
			t.Logf("Y29-a UTC edit=%s planned=09:00 processed=%s status=%s reason=%s second=10:00 drafts=1", tc.edit, tc.arrival, tc.status, tc.reason)
		})
	}
}

func planManagerDenial(a *workFixture, owner, kind string, target M, condition string, input M) string {
	a.t.Helper()
	ticket, intent := a.ticket(owner, kind, target, condition, input)
	intent["intent_id"] = str(a.get("c", "/capabilities"), "intent_window") + "." + uuid.NewString()
	a.send("c", "POST", "/operations", intent, "", "", 404)
	return str(ticket, "key")
}

func planGovernanceResources(f *plansFixture, a *workFixture, aid string) func() {
	f.t.Helper()
	grant, agentToken, userToken := uuid.NewString(), uuid.NewString(), uuid.NewString()
	f.exec(`INSERT INTO collaboration_grants(id,resource_id,owner_id,grantee_id,role,status,short_code,applied_at,decided_at,decided_by)
        VALUES($1,$2,$3,$4,'caller','active','123456',clock_timestamp(),clock_timestamp(),$3)`, grant, aid, f.owner, f.other)
	token, prefix, err := credential.GenerateAgentToken()
	require.NoError(f.t, err)
	f.exec(`INSERT INTO agent_tokens(id,agent_id,creator_user_id,name,prefix,token_hash,scopes,status,redeemed_at)
        VALUES($1,$2,$3,'agent-credential',$4,$5,ARRAY['agent:pull','agent:call'],'active_runtime',clock_timestamp())`, agentToken, aid, f.owner, prefix, credential.FastTokenHash(token))
	token, prefix, err = credential.GenerateUserToken()
	require.NoError(f.t, err)
	f.exec(`INSERT INTO user_tokens(id,user_id,name,prefix,token_hash) VALUES($1,$2,'personal-credential',$3,$4)`, userToken, f.owner, prefix, credential.FastTokenHash(token))
	api := a.api.Group("/api/v1")
	jwt := auth.JWTMiddlewareWithUserStatus(f.cfg.JWTSecret, auth.NewDBUserStatusChecker(f.db))
	a.api.HTTPErrorHandler = func(err error, c echo.Context) {
		if !c.Response().Committed {
			_ = httpx.SendError(c, err)
		}
	}
	agent.NewHandler(agent.NewService(f.db, f.cfg), f.cfg).RegisterProtected(api, jwt)
	agent.NewRegistrationHandler(agent.NewRegistrationService(f.db, f.cfg)).RegisterProtected(api, jwt)
	agentgrant.NewHandler(f.db, f.cfg, f.runtime).Register(api, jwt)
	usertoken.NewHandler(usertoken.NewService(f.db)).Register(api, jwt)
	check := func(actor, method, path string, body M, status int) *httptest.ResponseRecorder {
		f.t.Helper()
		req := httptest.NewRequest(method, "/api/v1"+path, bytes.NewReader(canonical(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+a.tokens[actor])
		rec := httptest.NewRecorder()
		a.api.ServeHTTP(rec, req)
		require.Equal(f.t, status, rec.Code)
		return rec
	}
	check("c", "DELETE", "/creator/agents/"+aid, nil, 404)
	check("c", "DELETE", "/creator/agent-tokens/"+agentToken, nil, 404)
	check("c", "DELETE", "/user-tokens/"+userToken, nil, 404)
	path := "/creator/agents/" + aid + "/collaborators"
	check("c", "GET", path, nil, 404)
	check("c", "POST", path+"/"+grant+"/revoke", M{"version": 1}, 404)
	return func() {
		f.t.Helper()
		for route, id := range map[string]string{"/creator/agents/" + aid: aid, "/creator/agent-tokens?agent_id=" + aid: agentToken, "/user-tokens/" + userToken: userToken, path: grant} {
			rec := check("a", "GET", route, nil, 200)
			require.True(f.t, bytes.Contains(rec.Body.Bytes(), []byte(id)), "owner lost resource visibility")
		}
		require.Equal(f.t, "1", f.value(`SELECT count(*)::text FROM agents a
            JOIN agent_tokens t ON t.agent_id=a.id AND t.creator_user_id=a.creator_id
            JOIN user_tokens u ON u.user_id=a.creator_id JOIN collaboration_grants g ON g.resource_id=a.id AND g.owner_id=a.creator_id
            WHERE a.id=$1 AND a.creator_id=$2 AND a.lifecycle_status='active' AND t.id=$3 AND t.status='active_runtime'
            AND t.revoked_at IS NULL AND u.id=$4 AND u.revoked_at IS NULL AND g.id=$5 AND g.grantee_id=$6 AND g.version=1 AND g.status='active'`,
			aid, f.owner, agentToken, userToken, grant, f.other))
	}
}

func planGovernanceTransitions(a *workFixture, who string) []M {
	a.t.Helper()
	duties := map[string]string{"term": "self", "agent": "agent_owner", "agent_credential": "credential_owner", "credential": "credential_owner",
		"grant": "agent_owner", "session": "session_owner", "session_member": "session_owner", "plan": "plan_owner", "period": "plan_owner",
		"connection": "connection_owner", "binding": "plan_owner", "copy": "recipient", "roster": "roster_manager"}
	var facts []M
	rows := a.get(who, "/my/transition")
	require.Nil(a.t, rows["next_cursor"])
	for _, entry := range list(rows, "items") {
		row := entry.(M)
		require.True(a.t, exact(row, "category", "reference", "status", "responsible", "at"))
		require.NotEmpty(a.t, row["reference"])
		category := str(row, "category")
		if category == "offer" {
			require.Contains(a.t, []string{"item_owner", "applicant"}, row["responsible"])
		} else {
			require.Equal(a.t, duties[category], row["responsible"], category)
		}
		if category != "roster" {
			facts = append(facts, row)
		}
	}
	return facts
}

func TestPlansGovernanceRosterManagerCannotActForMember(t *testing.T) {
	f := plansSetup(t)
	f.cfg.WorkExtensions = "plans:on,rosters:on,sessions:on"
	f.cfg.AgentSharingMode = "on"
	f.exec(`UPDATE work_mode SET extensions=extensions||'{"sessions":"on"}' WHERE singleton`)
	a := f.replica()
	a.users["r"] = f.user()
	var version int64
	require.NoError(t, f.db.QueryRow(f.ctx, "SELECT token_version FROM users WHERE id=$1", a.users["r"]).Scan(&version))
	token, err := auth.GenerateTokenWithVersion(a.users["r"], f.cfg.JWTSecret, time.Hour, version)
	require.NoError(t, err)
	a.tokens["r"] = token
	rid, original := f.makeRoster()
	members := map[string]string{"a": original}
	for _, who := range []string{"b", "r", "c"} {
		members[who] = f.invite(f.owner, rid, a.users[who])
		f.roster(a.users[who], "roster.accept", rid, members[who])
	}
	f.roster(f.owner, "roster.transfer", rid, members["c"])
	require.Equal(t, "insufficient", a.get("c", "/rosters/"+rid+"/stats")["status"])
	require.Len(t, list(a.get("c", "/rosters/"+rid+"/members"), "items"), 4)
	aid := f.agent(f.owner, "private")
	verifyResources := planGovernanceResources(f, a, aid)
	verifyResources()
	session := a.act("a", "session.create", "/sessions", M{}, "", M{"agent_id": aid, "title": "个人会话"}, 201)
	sid := str(session, "session_id")
	path := "/sessions/" + sid
	invited := a.act("a", "session.invite", path+"/invitations", M{"session_id": sid}, str(session, "revision"), M{"role": "observer", "share_history": true}, 201)
	a.act("b", "session.apply", "/session-invitations/apply", M{}, "", M{"token": invited["fragment"]}, 200)
	application := list(a.get("b", "/session-invitations"), "items")[0].(M)
	memberTarget := M{"session_id": sid, "member_id": invited["member_id"]}
	approve := M{"applicant_ref": application["applicant_ref"], "check_code": application["check_code"], "share_history": true}
	sessionKey := planManagerDenial(a, "a", "session.confirm", memberTarget, "G2", approve)
	a.send("a", "POST", path+"/members/"+str(invited, "member_id")+"/confirm", approve, sessionKey, "G2", 200)
	planManagerDenial(a, "a", "session.archive", M{"session_id": sid}, str(a.get("a", path), "revision"), M{"archived": true})
	pid := f.create(f.draft("未公开的协作草稿"))
	sender := f.sender(pid)
	binding := f.value("SELECT id::text FROM work_plan_bindings WHERE plan_id=$1 AND connection_id=$2", pid, sender.connection)
	f.process(f.schedule(pid))
	draft := str(f.period(pid), "item_id")
	personal := str(f.ok(f.owner, "plan.create", "", M{}, f.personal(aid), planWrite), "plan_id")
	planManagerDenial(a, "a", "plan.unbind", M{"plan_id": pid, "binding_id": binding}, "A2", M{})
	planManagerDenial(a, "a", "plan.disable", M{"plan_id": personal}, "A1", M{})
	period := f.period(pid)
	planManagerDenial(a, "a", "plan.manual", M{"plan_id": pid, "period_key": f.key}, str(period, "revision"), M{"manual_id": uuid.NewString(), "seen_count": 0, "reason": "复核本期"})
	item, owner := inboxHTTPPublish(a, M{})
	area := "/items/" + item
	planManagerDenial(a, "a", "item.cancel", M{"item_id": item}, str(a.get("a", area), "revision"), M{"owner_term": owner, "reason_code": "changed_scope"})
	offer := inboxHTTPVerify(a, item, owner, "L", "b")
	accept := M{"slot": "L", "brief_ref": offer["brief_ref"], "effects_ref": offer["effects_ref"]}
	acceptKey := planManagerDenial(a, "b", "offer.accept", M{"offer_id": offer["offer_id"]}, "F3", accept)
	lead := obj(a.send("b", "POST", "/offers/"+str(offer, "offer_id")+"/accept", accept, acceptKey, "F3", 200), "result")
	inboxHTTPAppoint(a, item, owner, "R1", "r")
	leadID := str(lead, "term_id")
	planManagerDenial(a, "b", "term.end", M{"item_id": item, "term_id": leadID}, "T1", M{"actor_term": leadID, "reason_code": "leave"})
	sent, criteria := inboxHTTPDeliver(a, item, leadID)
	review := area + "/reviews/" + str(sent, "review_id")
	detail := a.get("r", review)
	target := M{"item_id": item, "review_id": sent["review_id"]}
	planManagerDenial(a, "b", "review.withdraw", target, str(detail, "revision"), M{"base": detail["base"]})
	decision := M{"base": detail["base"], "decision": M{"outcome": "accepted", "criterion_ids": criteria, "reason": nil}}
	decisionKey := planManagerDenial(a, "r", "review.decide", target, str(detail, "revision"), decision)
	for _, route := range []string{area, review, path, "/plans/" + pid, "/plans/" + personal, "/plans/" + pid + "/periods", "/plans/" + pid + "/bindings", "/plans/" + pid + "/events", "/items/" + draft} {
		a.send("c", "GET", route, nil, "", "", 404)
	}
	require.Empty(t, a.get("c", "/plan-connections")["items"])
	require.Len(t, a.get("a", "/plan-connections")["items"], 1)
	require.Empty(t, planGovernanceTransitions(a, "c"))
	for _, who := range []string{"a", "b", "r"} {
		before := planGovernanceTransitions(a, who)
		require.NotEmpty(t, before)
		result := a.act(who, "roster.leave", "/rosters/"+rid+"/members/"+members[who]+"/leave", M{"roster_id": rid, "membership_id": members[who]}, f.rv(rid), M{}, 200)
		require.Equal(t, "ended", result["outcome"])
		require.True(t, f.hasTransition(a.users[who], "roster", "ended"))
		require.ElementsMatch(t, before, planGovernanceTransitions(a, who))
		a.send(who, "GET", "/rosters/"+rid+"/members", nil, "", "", 404)
	}
	require.Len(t, list(a.get("c", "/rosters/"+rid+"/members"), "items"), 1)
	verifyResources()
	require.Equal(t, sid, a.get("b", path)["session_id"])
	require.Equal(t, "未公开的协作草稿", a.get("a", "/items/"+draft)["title"])
	require.Equal(t, "1", f.value("SELECT count(*)::text FROM work_plan_bindings WHERE id=$1 AND ended_at IS NULL", binding))
	require.Equal(t, "2", f.value("SELECT count(*)::text FROM work_plans WHERE owner_id=$1 AND enabled", f.owner))
	require.Equal(t, "pending", a.get("b", review)["status"])
	require.Equal(t, "0", f.value("SELECT count(*)::text FROM work_decisions WHERE item_id=$1", item))
	a.send("r", "POST", review+"/decision", decision, decisionKey, str(detail, "revision"), 200)
	require.True(t, f.hasTransition(a.users["r"], "copy", "valid"))
	a.send("c", "GET", review, nil, "", "", 404)
	f.exec("UPDATE work_accounts SET eligible=false,pilot=false WHERE user_id=$1", f.owner)
	h := NewHandler(f.db, f.cfg, f.runtime)
	require.NoError(t, h.Tick(f.ctx))
	verifyResources()
	require.Equal(t, "1", f.value("SELECT count(*)::text FROM work_items WHERE id=$1 AND frozen_at IS NOT NULL AND closed_at IS NULL", draft))
	require.Equal(t, "false", f.value("SELECT enabled::text FROM work_plans WHERE id=$1", pid))
	require.Equal(t, "1", f.value(`SELECT count(*)::text FROM work_plan_bindings b JOIN work_plan_connections s ON s.id=b.connection_id
        WHERE b.id=$1 AND b.ended_at IS NOT NULL AND s.revoked_at IS NOT NULL`, binding))
	require.Equal(t, "true", f.value("SELECT enabled::text FROM work_plans WHERE id=$1", personal))
	require.Equal(t, "accepted", a.get("r", review)["status"])
	a.send("a", "GET", "/items/"+draft, nil, "", "", 404)
	f.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.owner)
	require.NoError(t, h.Tick(f.ctx))
	require.Equal(t, "false", f.value("SELECT enabled::text FROM work_plans WHERE id=$1", personal))
	require.Equal(t, "accepted", a.get("r", review)["status"])
	require.True(t, f.hasTransition(f.other, "grant", "holder_action"))
	require.Empty(t, planGovernanceTransitions(a, "c"))
	t.Log("Y30-c 名册管理员无法代签或变更资源，三人仅退名册保持原关系，撤试点冻结协作，停账号关闭个人计划")
}
