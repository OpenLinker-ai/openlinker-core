package collaboration

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (f *plansFixture) makeRoster() (string, string) {
	f.t.Helper()
	v := f.ok(f.owner, "roster.create", "", M{}, M{"name": "Directory"}, planRosterWrite)
	require.Equal(f.t, "R1", v["revision"])
	return str(v, "roster_id"), str(v, "membership_id")
}
func (f *plansFixture) invite(manager, rid, member string) string {
	f.t.Helper()
	ref := f.value("select applicant_ref from work_accounts where user_id=$1", member)
	v := f.ok(manager, "roster.invite", f.rv(rid), M{"roster_id": rid}, M{"account_ref": ref}, planRosterWrite)
	return str(v, "membership_id")
}
func (f *plansFixture) rv(rid string) string {
	return "R" + f.value("select revision::text from work_rosters where id=$1", rid)
}
func (f *plansFixture) roster(actor, kind, rid, mid string) M {
	f.t.Helper()
	return f.ok(actor, kind, f.rv(rid), M{"roster_id": rid, "membership_id": mid}, M{}, planRosterWrite)
}
func (f *plansFixture) hasTransition(actor, category, status string) bool {
	f.t.Helper()
	all := f.list(actor, nil, planTransition)
	for _, row := range all {
		require.True(f.t, exact(row, "category", "reference", "status", "responsible", "at"))
		require.NotEmpty(f.t, str(row, "responsible"))
		require.NotEmpty(f.t, str(row, "reference"))
		if str(row, "category") == category && str(row, "status") == status {
			return true
		}
	}
	return false
}
func TestPlansRosterExitReentryAndHandover(t *testing.T) {
	f := plansSetup(t)
	rid, manager := f.makeRoster()
	target := M{"roster_id": rid}
	private := f.create(f.draft("Member private words"))
	f.process(f.schedule(private))
	oid := f.value("select id::text from work_terms where user_id=$1 and slot='O'", f.owner)
	mid := f.invite(f.owner, rid, f.other)
	require.Len(t, f.list(f.other, nil, planRosters), 1)
	_, e := f.run(f.other, "", "", target, M{}, planMembers)
	require.Error(t, e)
	_, e = f.run(f.third, "roster.accept", f.rv(rid), M{"roster_id": rid, "membership_id": mid}, M{}, planRosterWrite)
	require.Error(t, e)
	f.roster(f.other, "roster.accept", rid, mid)
	require.Len(t, f.list(f.other, target, planMembers), 2)
	_, e = f.run(f.other, "roster.transfer", f.rv(rid), M{"roster_id": rid, "membership_id": mid}, M{}, planRosterWrite)
	require.Error(t, e)
	f.roster(f.owner, "roster.transfer", rid, mid)
	before := f.rv(rid)
	_, e = f.run(f.owner, "roster.remove", before, M{"roster_id": rid, "membership_id": mid}, M{}, planRosterWrite)
	require.Error(t, e)
	r := f.roster(f.owner, "roster.leave", rid, manager)
	require.True(t, exact(r, "outcome", "event_ref"))
	require.Equal(t, "ended", r["outcome"])
	require.Equal(t, "true", f.value("select enabled::text from work_plans where id=$1", private))
	require.Equal(t, "true", f.value("select (ended_at is null)::text from work_terms where id=$1", oid))
	require.True(t, f.hasTransition(f.owner, "roster", "ended"))
	require.True(t, f.hasTransition(f.owner, "plan", "valid"))
	require.True(t, f.hasTransition(f.owner, "term", "valid"))
	require.False(t, f.hasTransition(f.other, "term", "valid"))
	_, e = f.run(f.owner, "", "", target, M{}, planMembers)
	require.Error(t, e)
	next := f.invite(f.other, rid, f.owner)
	require.NotEqual(t, manager, next)
	_, e = f.run(f.owner, "roster.leave", f.rv(rid), M{"roster_id": rid, "membership_id": manager}, M{}, planRosterWrite)
	require.Error(t, e)
	f.roster(f.owner, "roster.accept", rid, next)
	require.Equal(t, "member", f.list(f.owner, nil, planRosters)[0]["role"])
	_, e = f.run(f.owner, "", "", target, M{}, planRosterStats)
	require.Error(t, e)
	for _, rows := range [][]M{f.list(f.other, nil, planTransition), f.list(f.other, target, planMembers), f.list(f.other, nil, planRosters)} {
		data, err := json.Marshal(rows)
		require.NoError(t, err)
		for _, privateValue := range []string{f.owner, oid, private, "Member private words", "@example.invalid"} {
			require.NotContains(t, string(data), privateValue)
		}
	}
	f.roster(f.other, "roster.remove", rid, next)
	require.Empty(t, f.list(f.owner, nil, planRosters))
	f.ok(f.other, "roster.close", f.rv(rid), target, M{}, planRosterWrite)
	require.Empty(t, f.list(f.other, nil, planRosters))
}

func TestPlansRosterGuardExpiredInvitationAndCompetingTransfers(t *testing.T) {
	f := plansSetup(t)
	rid, _ := f.makeRoster()
	first := f.invite(f.owner, rid, f.other)
	f.exec("update work_roster_members set invited_at=clock_timestamp()-interval '8 days',expires_at=clock_timestamp()-interval '1 day' where id=$1", first)
	_, e := f.run(f.other, "roster.accept", f.rv(rid), M{"roster_id": rid, "membership_id": first}, M{}, planRosterWrite)
	require.Error(t, e)
	require.Empty(t, f.list(f.other, nil, planRosters))
	m2 := f.invite(f.owner, rid, f.other)
	f.roster(f.other, "roster.accept", rid, m2)
	m3 := f.invite(f.owner, rid, f.third)
	f.roster(f.third, "roster.accept", rid, m3)
	v := f.rv(rid)
	result := make(chan error, 2)
	for _, m := range []string{m2, m3} {
		go func() {
			_, err := f.run(f.owner, "roster.transfer", v, M{"roster_id": rid, "membership_id": m}, M{}, planRosterWrite)
			result <- err
		}()
	}
	require.NotEqual(t, (<-result) == nil, (<-result) == nil)
	require.Equal(t, "1", f.value("select count(*)::text from work_roster_members where roster_id=$1 and role='manager' and ended_at is null", rid))
	_, e = f.run(f.owner, "roster.transfer", "", M{"roster_id": rid, "membership_id": m2}, M{}, func(c *command) (M, error) { return nil, planRosterGuard(c, nil) })
	require.Error(t, e)
}

func TestPlansRosterPilotAndAccountContingencies(t *testing.T) {
	f := plansSetup(t)
	rid, _ := f.makeRoster()
	mid := f.invite(f.owner, rid, f.other)
	f.roster(f.other, "roster.accept", rid, mid)
	pid := f.create(f.draft("subject"))
	job := f.schedule(pid)
	f.exec("update work_accounts set pilot=false,eligible=false where user_id=$1", f.owner)
	f.process(job)
	require.Equal(t, "0", f.value("select count(*)::text from work_plan_occurrences where plan_id=$1", pid))
	require.Equal(t, "2", f.value("select count(*)::text from work_roster_members where roster_id=$1 and ended_at is null", rid))
	f.exec("update work_accounts set pilot=true,eligible=true where user_id=$1", f.owner)
	_, e := f.run(f.owner, "", "", M{"plan_id": pid}, M{}, planRead)
	require.Error(t, e)
	require.Len(t, f.list(f.owner, nil, planRosters), 1)
	f.exec("update users set disabled_at=clock_timestamp() where id=$1", f.other)
	require.Len(t, f.list(f.owner, M{"roster_id": rid}, planMembers), 1)
	f.exec("update users set disabled_at=null where id=$1", f.other)
	require.Empty(t, f.list(f.other, nil, planRosters))
	require.Len(t, f.list(f.owner, M{"roster_id": rid}, planMembers), 1)
	_, e = f.run(f.owner, "roster.transfer", f.rv(rid), M{"roster_id": rid, "membership_id": mid}, M{}, planRosterWrite)
	require.Error(t, e)
	_, e = f.run(f.owner, "", "", nil, nil, func(c *command) (M, error) { c.query = url.Values{"user_id": {f.other}}; return planTransition(c) })
	require.Error(t, e)
}

func TestPlansMonthlyDisclosureCannotBeSliced(t *testing.T) {
	f := plansSetup(t)
	rid, admin := f.makeRoster()
	target := M{"roster_id": rid}
	read := func() M { return f.ok(f.owner, "", "", target, nil, planRosterStats) }
	require.Equal(t, "insufficient", read()["status"])
	for _, param := range []string{"actor", "user_id", "month", "since", "limit", "offset", "group", "export"} {
		_, err := f.run(f.owner, "", "", target, nil, func(c *command) (M, error) { c.query = url.Values{param: {"1"}}; return planRosterStats(c) })
		require.Error(t, err)
	}
	today := time.Now().UTC()
	start := time.Date(today.Year(), today.Month()-2, 1, 0, 0, 0, 0, time.UTC)
	from := start.AddDate(0, -2, 0)
	f.exec("update work_rosters set created_at=$2,stats_approved_at=$2 where id=$1", rid, from)
	f.exec("update work_roster_members set invited_at=$2,joined_at=$2 where id=$1", admin, from)
	snapshot := map[string]bool{admin: true}
	for i := 1; i < 10; i++ {
		u := f.user()
		m := uuid.NewString()
		f.exec("insert into work_roster_members(id,roster_id,user_id,account_generation,role,invited_at,joined_at) values ($1,$2,$3,1,'member',$4,$4)", m, rid, u, from)
		snapshot[m] = i < 5
	}
	_, err := f.publishMonth(rid, start.AddDate(0, 1, 0), snapshot)
	require.Error(t, err)
	wrong := map[string]bool{}
	for k, v := range snapshot {
		if k != admin {
			wrong[k] = v
		}
	}
	_, err = f.publishMonth(rid, start, wrong)
	require.Error(t, err)
	_, err = f.publishMonth(rid, start, snapshot)
	require.NoError(t, err)
	row := read()
	require.True(t, exact(row, "month", "status", "gap_band"))
	require.Equal(t, "published", row["status"])
	require.Equal(t, "5–9", row["gap_band"])
	snapshot[admin] = false
	_, err = f.publishMonth(rid, start, snapshot)
	require.Error(t, err)
	require.Equal(t, row, read())
	f.exec("update work_rosters set stats_approved_at=null where id=$1", rid)
	require.Nil(t, read()["gap_band"])
}

func TestPlansHoldersSeeOnlyOwnActionReferences(t *testing.T) {
	f := plansSetup(t)
	agent := uuid.NewString()
	f.exec("insert into agents(id,creator_id,slug,name,description,endpoint_url,price_per_call_cents,visibility) values($1,$2,$3,'secret agent','sensitive','https://example.invalid',0,'private')", agent, f.owner, "a-"+agent)
	g := uuid.NewString()
	f.exec(`insert into collaboration_grants(id,resource_id,owner_id,grantee_id,role,status,short_code,applied_at,decided_at,decided_by)
	values($1,$2,$3,$4,'caller','active','123456',clock_timestamp(),clock_timestamp(),$3)`, g, agent, f.owner, f.other)
	f.exec("insert into user_tokens(user_id,name,prefix,token_hash) values ($1,'secret-credential',$2,$3)", f.owner, "ol_user_"+strings.ReplaceAll(g, "-", ""), uuid.NewString())
	require.True(t, f.hasTransition(f.owner, "agent", "valid"))
	require.True(t, f.hasTransition(f.owner, "credential", "valid"))
	require.True(t, f.hasTransition(f.owner, "grant", "valid"))
	require.True(t, f.hasTransition(f.other, "grant", "valid"))
	require.False(t, f.hasTransition(f.third, "grant", "valid"))
	f.exec("update users set disabled_at=clock_timestamp() where id=$1", f.other)
	require.True(t, f.hasTransition(f.owner, "grant", "holder_action"))
	for _, actor := range []string{f.owner, f.third} {
		raw := fmt.Sprint(f.list(actor, nil, planTransition))
		for _, secret := range []string{"secret-credential", "secret agent", "sensitive", f.other, "123456", "ol_user_"} {
			require.NotContains(t, raw, secret)
		}
	}
}

func (f *plansFixture) publishMonth(roster string, month time.Time, snapshot map[string]bool) (string, error) {
	f.t.Helper()
	var band string
	_, err := f.run("", "", "", nil, nil, func(c *command) (M, error) {
		var e error
		band, e = publishRosterMonth(c, roster, month, snapshot)
		return nil, e
	})
	return band, err
}
