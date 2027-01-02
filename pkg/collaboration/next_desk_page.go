package collaboration

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/jackc/pgx/v5"
)

type deskFilter struct {
	Purpose, Lane, Source, Role, Due, Zone string
	Limit                                  int
}

type deskMember struct {
	Source   string `json:"s"`
	Key      string `json:"k"`
	Ref      string `json:"a"`
	Revision string `json:"d"`
	Group    string `json:"g"`
	Lane     string `json:"l"`
}

type deskFence struct {
	State string `json:"state"`
	After string `json:"after,omitempty"`
}

type deskPage struct {
	Filter                                              deskFilter
	Members                                             []deskMember
	Fences                                              map[string]deskFence
	ID, Login, Policy, Site, Kind, Group, Source, After string
	Pos                                                 int
	AsOf, Expiry                                        time.Time
	Complete, Updates, Notified                         bool
}

func deskFilterFor(c *command, purpose string) (deskFilter, error) {
	f := deskFilter{Purpose: purpose, Limit: 20}
	if purpose == "desk" {
		f.Lane = "mine"
	}
	for k, values := range c.query {
		if len(values) != 1 || values[0] == "" {
			return f, fail(422, "invalid_filter")
		}
		v := values[0]
		if k == "limit" {
			n, err := strconv.Atoi(v)
			if err != nil || n < 1 || n > 100 || strconv.Itoa(n) != v {
				return f, fail(422, "invalid_filter")
			}
			f.Limit = n
			continue
		}
		if k == "cursor" {
			if !isID(v) {
				return f, fail(409, "invalid_cursor")
			}
			continue
		}
		if purpose != "desk" {
			return f, fail(422, "invalid_filter")
		}
		switch k {
		case "lane":
			if !slices.Contains([]string{"mine", "waiting", "later", "verify"}, v) {
				return f, fail(422, "invalid_filter")
			}
			f.Lane = v
		case "role":
			if !slices.Contains([]string{"O", "L", "R", "author", "executor", "approver", "owner", "member", "operator", "other"}, v) {
				return f, fail(422, "invalid_filter")
			}
			f.Role = v
		case "source":
			if deskSources[v] == nil {
				return f, fail(422, "invalid_filter")
			}
			f.Source = v
		case "due":
			if !slices.Contains([]string{"overdue", "today", "week", "none", "hard"}, v) {
				return f, fail(422, "invalid_filter")
			}
			f.Due = v
		case "zone":
			if v == "Local" {
				return f, fail(422, "invalid_filter")
			}
			if _, err := time.LoadLocation(v); err != nil {
				return f, fail(422, "invalid_filter")
			}
			f.Zone = v
		default:
			return f, fail(422, "invalid_filter")
		}
	}
	return f, nil
}

func (f deskFilter) matches(r *deskRow, now time.Time) bool {
	if f.Source != "" && f.Source != r.source || f.Role != "" && r.Role != f.Role {
		return false
	}
	switch f.Due {
	case "overdue":
		return !r.Due.IsZero() && !r.Due.After(now)
	case "hard":
		return !r.Hard.IsZero()
	case "none":
		return r.Due.IsZero() && r.Hard.IsZero()
	case "today", "week":
		d := r.deadline()
		days := 1
		if f.Due == "week" {
			days = 7
		}
		zone, err := time.LoadLocation(f.Zone)
		if err != nil || d.IsZero() {
			return false
		}
		year, month, day := now.In(zone).Date()
		start := time.Date(year, month, day, 0, 0, 0, 0, zone)
		end := time.Date(year, month, day+days, 0, 0, 0, 0, zone)
		return !d.Before(start) && d.Before(end)
	}
	return true
}

func (r *deskRow) deadline() time.Time {
	if r.Hard.IsZero() || !r.Due.IsZero() && r.Due.Before(r.Hard) {
		return r.Due
	}
	return r.Hard
}

func (r *deskRow) priority(now time.Time) (int, time.Time) {
	if !r.Hard.IsZero() && !r.Hard.After(now.Add(24*time.Hour)) {
		return 0, r.Hard
	}
	if !r.Due.IsZero() && !r.Due.After(now) {
		return 1, r.Due
	}
	if d := r.deadline(); !d.IsZero() {
		return 2, d
	}
	return 3, time.Time{}
}

func (r *deskRow) member() deskMember {
	return deskMember{Source: r.source, Key: r.Key, Ref: r.ref, Revision: r.revision, Group: r.group, Lane: r.Lane}
}

func (p *deskPage) freeze(rows deskRows) {
	type rank struct {
		ref             string
		priority        int
		deadline, since time.Time
	}
	all := make([]rank, 0, len(rows))
	for ref, r := range rows {
		priority, deadline := r.priority(p.AsOf)
		all = append(all, rank{ref, priority, deadline, r.Since})
	}
	slices.SortFunc(all, func(a, b rank) int {
		return cmp.Or(cmp.Compare(a.priority, b.priority), a.deadline.Compare(b.deadline), a.since.Compare(b.since), cmp.Compare(a.ref, b.ref))
	})
	p.Members = make([]deskMember, 0, len(all))
	for _, r := range all {
		p.Members = append(p.Members, rows[r.ref].member())
	}
}

func deskOpenPage(c *command, purpose string) (*deskPage, error) {
	f, err := deskFilterFor(c, purpose)
	if err != nil {
		return nil, err
	}
	if !c.eligible || c.nextState == nil || !c.nextState.coherent || !c.nextState.eligible {
		return nil, fail(404, "unavailable")
	}
	login := c.nextLogin()
	if login == "" {
		return nil, fail(403, "login_required")
	}
	principal := auth.PrincipalFrom(c.http)
	site := principal.LoginSite
	if site == "" {
		site = c.cfg.FrontendURL
	}
	end := c.now.Add(5 * time.Minute)
	if !principal.LoginEnd.IsZero() && principal.LoginEnd.Before(end) {
		end = principal.LoginEnd
	}
	if !end.After(c.now) {
		return nil, fail(401, "signed_out")
	}
	policy := c.digest("desk.policy", []any{c.modeEpoch, c.controlEpoch, c.inviteEpoch, c.extensions, c.cfg.AgentSharingMode, c.nextState.control, c.nextState.member, c.nextState.versions, c.nextState.modes, c.loginVersion})
	p := &deskPage{Filter: f, Login: login, Site: c.digest("desk.site", site), Policy: policy, AsOf: c.now, Expiry: end,
		Fences: map[string]deskFence{}, Complete: true}
	cursor, group := c.query.Get("cursor"), str(c.target, "group_ref")
	if cursor == "" {
		if group != "" {
			return nil, fail(409, "invalid_cursor")
		}
		return p, nil
	}
	err = c.tx.QueryRow(c.ctx, `SELECT p.page_ref::text,p.filters,p.as_of,p.expires_at,p.source_fences,p.members,p.notified,
 k.kind,k.scan_pos,COALESCE(k.group_ref::text,''),COALESCE(k.source,''),COALESCE(k.after_key,'')
 FROM work_desk_pages k JOIN work_desk_page_sessions p ON p.page_ref=k.page_ref WHERE k.cursor=$1
 AND p.user_id=$2 AND p.epoch=$3 AND p.deployment=$4 AND p.incarnation=$5 AND p.site_digest=$6
 AND p.login_digest=$7 AND p.policy_digest=$8 AND p.expires_at>$9 AND p.ordering=1`,
		cursor, c.actor, c.epoch, c.deployment, c.incarnation, p.Site, p.Login, p.Policy, c.now).Scan(&p.ID, &p.Filter, &p.AsOf, &p.Expiry, &p.Fences, &p.Members, &p.Notified,
		&p.Kind, &p.Pos, &p.Group, &p.Source, &p.After)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fail(409, "invalid_cursor")
	}
	if err != nil {
		return nil, err
	}
	if group != p.Group || f.Purpose != p.Filter.Purpose {
		return nil, fail(409, "invalid_cursor")
	}
	if group != "" {
		if !c.query.Has("lane") {
			f.Lane = p.Filter.Lane
		}
		if !c.query.Has("due") {
			f.Due = p.Filter.Due
		}
		if !c.query.Has("zone") {
			f.Zone = p.Filter.Zone
		}
		if !c.query.Has("source") {
			f.Source = p.Filter.Source
		}
		if !c.query.Has("role") {
			f.Role = p.Filter.Role
		}
	}
	if !c.query.Has("limit") {
		f.Limit = p.Filter.Limit
	}
	if p.Kind == "source" && p.Source == f.Source && p.Filter.Source == "" {
		p.Filter.Source = f.Source
	}
	if f != p.Filter {
		return nil, fail(409, "invalid_cursor")
	}
	return p, nil
}

func deskMembersJSON(members []deskMember) []byte {
	out := make([]byte, 0, 2+len(members)*220)
	out = append(out, '[')
	for i, m := range members {
		if i > 0 {
			out = append(out, ',')
		}
		out = appendDeskString(append(out, `{"s":`...), m.Source)
		out = appendDeskString(append(out, `,"k":`...), m.Key)
		out = appendDeskString(append(out, `,"a":`...), m.Ref)
		out = appendDeskString(append(out, `,"d":`...), m.Revision)
		out = appendDeskString(append(out, `,"g":`...), m.Group)
		out = appendDeskString(append(out, `,"l":`...), m.Lane)
		out = append(out, '}')
	}
	return append(out, ']')
}

func (p *deskPage) firstCursor(c *command, kind string, pos int, group, source, after string) (any, error) {
	members := deskMembersJSON(p.Members)
	start := time.Now()
	err := c.lockSubject("desk.pages", c.actor+"."+p.Site)
	deskObserve(c.ctx, "lock", start)
	if err != nil {
		return nil, err
	}
	if !p.Expiry.After(c.now) {
		return nil, fail(409, "invalid_cursor")
	}
	slots := make([]string, 10)
	slotsForPage := deskSignatures{c: c}
	for i := range slots {
		slots[i] = slotsForPage.opaque("page.slot", p.Site, i)
	}
	batch := &pgx.Batch{}
	batch.Queue(`DELETE FROM work_desk_page_sessions WHERE page_ref IN (
 SELECT page_ref FROM work_desk_page_sessions WHERE deployment=$1 AND user_id=$2 AND site_digest=$3
 ORDER BY as_of DESC,page_ref OFFSET 9)`, c.deployment, c.actor, p.Site)
	var pageID, cursor string
	batch.Queue(`WITH allocated AS (
 INSERT INTO work_desk_page_sessions(page_ref,deployment,user_id,site_digest,incarnation,epoch,login_digest,policy_digest,
 filters,as_of,expires_at,source_fences,members)
 SELECT slot,$1,$2,$3,$5,$6,$7,$8,$9,$10,$11,$12,$13
 FROM unnest($4::uuid[]) WITH ORDINALITY AS slots(slot,pos)
 WHERE NOT EXISTS (SELECT FROM work_desk_page_sessions s WHERE s.page_ref=slot)
 ORDER BY pos LIMIT 1 ON CONFLICT(page_ref) DO NOTHING RETURNING page_ref)
 INSERT INTO work_desk_pages(page_ref,kind,scan_pos,group_ref,source,after_key)
 SELECT page_ref,$14,$15,$16,$17,$18 FROM allocated RETURNING page_ref::text,cursor::text`,
		c.deployment, c.actor, p.Site, slots, c.incarnation, c.epoch, p.Login, p.Policy, p.Filter, p.AsOf, p.Expiry, p.Fences, members,
		kind, pos, inboxOptional(group), inboxOptional(source), inboxOptional(after)).QueryRow(func(row pgx.Row) error {
		return row.Scan(&pageID, &cursor)
	})
	err = c.tx.SendBatch(c.ctx, batch).Close()
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, errLockSetChanged
	}
	if err != nil {
		return nil, err
	}
	p.ID = pageID
	return cursor, nil
}

func (p *deskPage) cursor(c *command, kind string, pos int, group, source, after string) (any, error) {
	if p.ID == "" {
		return p.firstCursor(c, kind, pos, group, source, after)
	}
	var cursor string
	err := c.tx.QueryRow(c.ctx, `INSERT INTO work_desk_pages(page_ref,kind,scan_pos,group_ref,source,after_key)
 VALUES($1,$2,$3,$4,$5,$6) ON CONFLICT(page_ref,kind,scan_pos,group_ref,source,after_key)
 DO UPDATE SET scan_pos=EXCLUDED.scan_pos RETURNING cursor::text`,
		p.ID, kind, pos, inboxOptional(group), inboxOptional(source), inboxOptional(after)).Scan(&cursor)
	return cursor, err
}

func (p *deskPage) notice(c *command) error {
	if p.ID == "" || p.Notified {
		return nil
	}
	tag, err := c.tx.Exec(c.ctx, "UPDATE work_desk_page_sessions SET notified=true WHERE page_ref=$1 AND NOT notified", p.ID)
	if err == nil {
		p.Updates = tag.RowsAffected() > 0
	}
	return err
}

func (p *deskPage) sources() []string {
	if p.Filter.Source != "" {
		return []string{p.Filter.Source}
	}
	names := slices.Collect(maps.Keys(deskSources))
	sort.Strings(names)
	return names
}

func (p *deskPage) verifyKeys(c *command, name string, live deskRows) ([]deskRow, error) {
	seen := map[string]bool{}
	keys := []string{}
	for _, v := range p.Members {
		if v.Source != name || seen[v.Key] {
			continue
		}
		if _, ok := live[v.Ref]; ok {
			continue
		}
		seen[v.Key] = true
		keys = append(keys, v.Key)
	}
	var rows []deskRow
	for chunk := range slices.Chunk(keys, 100) {
		resolved, err := deskScanSource(c, name, deskQuery{Purpose: p.Filter.Purpose, Keys: chunk})
		if err != nil {
			return nil, err
		}
		rows = append(rows, resolved.rows...)
	}
	return rows, nil
}

func (p *deskPage) scan(c *command) (deskRows, error) {
	start := time.Now()
	live := deskRows{}
	coverage := map[string]deskFence{}
	partialSource := p.Kind == "source"
	old := p.ID != "" && !partialSource
	changed := false
	scope := deskSourceScope{adjacent: true}
	for _, name := range p.sources() {
		if p.Filter.Purpose == "desk" && !deskListed(c, name) {
			continue
		}
		query := deskQuery{Purpose: p.Filter.Purpose}
		if partialSource && name == p.Source {
			query.After = p.After
		}
		var batch deskBatch
		var err error
		if time.Since(start) < 1350*time.Millisecond {
			batch, err = scope.scan(c, name, query)
		} else {
			err = fail(503, "source_unavailable")
		}
		if c.ctx.Err() != nil {
			return nil, errors.Join(c.ctx.Err(), scope.close(c))
		}
		state := deskFence{State: "ready"}
		if err == nil && batch.after != "" {
			state.State, state.After = "partial", batch.after
		}
		if err == nil && (partialSource && name == p.Source || old && state.After != "") {
			if closeErr := scope.close(c); closeErr != nil {
				return nil, closeErr
			}
			prior, verifyErr := p.verifyKeys(c, name, live)
			err = verifyErr
			batch.rows = append(batch.rows, prior...)
		}
		if err != nil {
			state = deskFence{State: "unknown"}
		} else {
			for i := range batch.rows {
				r := &batch.rows[i]
				if p.Filter.matches(r, c.now) {
					live[r.ref] = r
				}
			}
		}
		coverage[name] = state
		if state.State != "ready" {
			p.Complete = false
		}
		if old && p.Fences[name] != state {
			changed = true
		}
	}
	if err := scope.close(c); err != nil {
		return nil, err
	}
	if p.Filter.Purpose == "desk" {
		deskMaskOperations(live)
	}
	if !old {
		p.Fences = coverage
		if partialSource {
			p.ID, p.Kind, p.Source, p.After = "", "", "", ""
			p.Pos, p.Notified = 0, false
			p.Updates = true
		}
		p.freeze(live)
		return live, nil
	}
	if len(live) != len(p.Members) {
		changed = true
	}
	allowed := deskRows{}
	for _, v := range p.Members {
		r, ok := live[v.Ref]
		if !ok || r.member() != v {
			changed = true
		}
		if ok && r.group == v.Group && r.Lane == v.Lane {
			allowed[v.Ref] = r
		}
	}
	for name, f := range p.Fences {
		if f.State != "ready" {
			p.Complete = false
		}
		if coverage[name].State == "unknown" {
			p.Fences[name] = coverage[name]
		}
	}
	if changed {
		p.Complete = false
		if err := p.notice(c); err != nil {
			return nil, err
		}
	}
	return allowed, nil
}

func (p *deskPage) coverage(c *command) ([]M, error) {
	out := []M{}
	for _, name := range slices.Sorted(maps.Keys(p.Fences)) {
		f := p.Fences[name]
		row := M{"source": name, "state": f.State}
		if f.State != "ready" {
			row["retry"] = "reload_source"
		}
		if f.After != "" {
			cursor, err := p.cursor(c, "source", 0, "", name, f.After)
			if err != nil {
				return nil, err
			}
			row["cursor"] = cursor
		}
		out = append(out, row)
	}
	return out, nil
}

func (p *deskPage) counts() (any, any) {
	if !p.Complete {
		return nil, nil
	}
	groups := map[string]bool{}
	byLane := map[string]map[string]bool{}
	counts := map[string]int{}
	for _, v := range p.Members {
		groups[v.Group] = true
		if byLane[v.Lane] == nil {
			byLane[v.Lane] = map[string]bool{}
		}
		byLane[v.Lane][v.Group] = true
		counts[v.Lane]++
	}
	lanes := M{}
	for _, lane := range []string{"mine", "waiting", "later", "verify"} {
		lanes[lane] = M{"actions": counts[lane], "groups": len(byLane[lane])}
	}
	return M{"groups": len(groups), "actions": len(p.Members)}, lanes
}

func (p *deskPage) groups(c *command, live deskRows) (M, error) {
	order := []string{}
	members := map[string][]string{}
	for _, m := range p.Members {
		if m.Lane != p.Filter.Lane {
			continue
		}
		if members[m.Group] == nil {
			order = append(order, m.Group)
		}
		members[m.Group] = append(members[m.Group], m.Ref)
	}
	more := p.Kind == "more"
	if more {
		order = []string{p.Group}
	}
	groups := []M{}
	seen := []*deskRow{}
	k := p.Pos
	if more {
		k = 0
	}
	for ; k < len(order) && len(groups) < p.Filter.Limit; k++ {
		group := order[k]
		refs := members[group]
		groupRows := make([]deskListAction, 0, min(len(refs), 5))
		n := 0
		if more {
			n = p.Pos
		}
		for ; n < len(refs) && len(groupRows) < 5; n++ {
			if r, ok := live[refs[n]]; ok {
				groupRows = append(groupRows, r.listAction())
				seen = append(seen, r)
			}
		}
		if len(groupRows) == 0 && !more {
			continue
		}
		row := M{"group_ref": group, "actions": groupRows, "more": nil}
		if n < len(refs) {
			cursor, err := p.cursor(c, "more", n, group, "", "")
			if err != nil {
				return nil, err
			}
			row["more"] = cursor
		}
		groups = append(groups, row)
	}
	if err := deskRemember(c, "desk", seen); err != nil {
		return nil, err
	}
	if more {
		if len(groups) == 0 {
			return nil, fail(409, "invalid_cursor")
		}
		out := groups[0]
		out["updates"], out["complete"], out["as_of"] = p.Updates, p.Complete, p.AsOf.UTC()
		return out, nil
	}
	coverage, err := p.coverage(c)
	if err != nil {
		return nil, err
	}
	counts, lanes := p.counts()
	out := M{"schema": 2, "lane": p.Filter.Lane, "as_of": p.AsOf.UTC(), "complete": p.Complete, "counts": counts, "lane_counts": lanes,
		"shown": M{"actions": len(seen), "groups": len(groups)}, "coverage": coverage, "groups": groups, "next": nil, "updates": p.Updates}
	if k < len(order) {
		out["next"], err = p.cursor(c, "groups", k, "", "", "")
	}
	return out, err
}

func deskList(c *command) (M, error) {
	p, err := deskOpenPage(c, "desk")
	if err != nil {
		return nil, err
	}
	rows, err := p.scan(c)
	if err != nil {
		return nil, err
	}
	return p.groups(c, rows)
}

func deskVersion(values ...any) string { return fmt.Sprint(values...) }
