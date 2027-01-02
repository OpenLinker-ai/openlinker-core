package main

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func testRosterReporting(f *adminFixture) {
	t := f.t
	tRoot := t
	p := f.planSource()
	f.invoke("mode", f.update("on", doc{"extensions": doc{"plans": "on", "rosters": "on"}}), true)
	f.localFeatures = "plans:on,rosters:on"
	cfg := &config.Config{JWTSecret: p.jwt, WorkBindingSecret: f.secret, WorkItemsMode: "on", WorkExtensions: f.localFeatures}
	p.api = echo.New()
	p.handler = collaboration.NewHandler(f.db, cfg, nil)
	p.handler.Register(p.api.Group("/api/v1"), auth.JWTMiddlewareWithUserStatus(cfg.JWTSecret, auth.NewDBUserStatusChecker(f.db)))
	today := p.now()
	month := time.Date(today.Year(), today.Month()-2, 1, 0, 0, 0, 0, time.UTC)
	first := month.AddDate(0, -2, 0)
	period := month.Format("2006-01")
	for _, test := range []struct {
		name    string
		gaps    int
		changed bool
		shown   bool
	}{
		{"approved", 5, false, true}, {"suppressed", 6, false, false}, {"changed", 5, true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			f.t = t
			defer func() { f.t = tRoot }()
			r := p.act("roster.create", "/rosters", doc{}, doc{"name": "private-raw-project"}, "")
			rid, mid := r["roster_id"].(string), r["membership_id"].(string)
			defer func() {
				_, e := f.db.Exec(context.Background(), "DELETE FROM work_rosters WHERE id=$1", rid)
				require.NoError(t, e)
			}()
			members := doc{mid: true}
			for n := 1; n < 10; n++ {
				id := uuid.NewString()
				user := f.user()
				if n == 1 {
					user = p.other
				}
				f.exec("INSERT INTO work_roster_members(id,roster_id,user_id,account_generation,role,invited_at,joined_at) VALUES ($1,$2,$3,1,'member',$4,$4)", id, rid, user, first)
				members[id] = n < test.gaps
			}
			stats := func() doc { return p.web(p.owner, "/rosters/"+rid+"/stats", nil, "", "", 200) }
			approval := func(revision int, enable bool) doc {
				return f.statement("roster-approval", uuid.NewString(), doc{"roster_id": rid, "revision": revision, "enabled": enable})
			}
			sign := func(statement doc) doc { return f.signed(statement, "governance", "reviewer") }
			report := func(revision int, date string, snapshot doc) doc {
				statement := f.statement("roster-report", uuid.NewString(), doc{"roster_id": rid, "revision": revision, "month": date, "snapshot_sha256": checksum(encoded(t, snapshot))})
				req := sign(statement)
				req["snapshot"] = snapshot
				return req
			}
			require.Equal(t, "insufficient", stats()["status"])
			p.web(p.other, "/rosters/"+rid+"/stats", nil, "", "", 404)
			f.invoke("roster-report", report(1, period, members), false)
			allow := approval(1, true)
			f.invoke("roster-approval", f.signed(allow, "reviewer", "recovery"), false)
			f.invoke("roster-approval", f.signed(allow, "governance"), false)
			f.invoke("roster-approval", sign(approval(2, true)), false)
			bad := copyDoc(allow)
			bad["issued_at"], bad["expires_at"] = first, first.Add(30*time.Minute)
			f.invoke("roster-approval", sign(bad), false)
			f.localFeatures = "plans:on"
			f.invoke("roster-approval", sign(allow), false)
			f.localFeatures = "plans:on,rosters:on"
			require.Equal(t, doc{"outcome": "enabled", "revision": "R2"}, f.invoke("roster-approval", sign(allow), true))
			f.invoke("roster-approval", sign(allow), false)
			f.invoke("roster-report", report(2, period, members), false)
			f.exec("UPDATE work_rosters SET created_at=$1,stats_approved_at=$1 WHERE id=$2", first, rid)
			f.exec("UPDATE work_roster_members SET joined_at=$1,invited_at=$1 WHERE id=$2", first, mid)
			if test.changed {
				f.exec("UPDATE work_roster_members SET joined_at=$1 WHERE id=$2", month.AddDate(0, 0, 2), mid)
			}
			f.invoke("roster-report", report(1, period, members), false)
			f.invoke("roster-report", report(2, today.Format("2006-01"), members), false)
			missing := copyDoc(members)
			delete(missing, mid)
			f.invoke("roster-report", report(2, period, missing), false)
			wrong := copyDoc(members)
			wrong[mid] = "true"
			f.invoke("roster-report", report(2, period, wrong), false)
			swapped := report(2, period, members)
			swapped["snapshot"] = missing
			f.invoke("roster-report", swapped, false)
			request := report(2, period, members)
			f.localFeatures = "plans:on"
			f.invoke("roster-report", request, false)
			f.localFeatures = "plans:on,rosters:on"
			require.Zero(t, f.count("SELECT count(*) FROM work_roster_reports WHERE roster_id=$1", rid))
			require.Equal(t, doc{"outcome": "sealed", "month": period}, f.invoke("roster-report", request, true))
			f.invoke("roster-report", request, false)
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_roster_reports WHERE roster_id=$1", rid))
			expected := doc{"month": period, "gap_band": nil, "status": "insufficient"}
			if test.shown {
				expected["gap_band"], expected["status"] = "5–9", "published"
			}
			require.Equal(t, expected, stats())
			p.web(p.other, "/rosters/"+rid+"/stats", nil, "", "", 404)
			f.localFeatures = "plans:on"
			require.Equal(t, doc{"outcome": "disabled", "revision": "R3"}, f.invoke("roster-approval", sign(approval(2, false)), true))
			f.localFeatures = "plans:on,rosters:on"
			f.invoke("roster-approval", sign(allow), false)
			require.Equal(t, "insufficient", stats()["status"])
			f.invoke("roster-approval", sign(approval(3, true)), true)
			require.Equal(t, "insufficient", stats()["status"])
		})
	}
}
