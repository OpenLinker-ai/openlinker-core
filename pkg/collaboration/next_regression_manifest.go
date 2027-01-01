package collaboration

import (
	"bytes"
	"crypto/hmac"
	"encoding/base64"
	"errors"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type regressionBudget struct {
	key, vector, configuration, blocked string
	checkouts                           []M
	used, reserved                      int
	seq                                 int64
}

func regressionBudgetLoad(c *command, group string, lock bool) (*regressionBudget, error) {
	b := &regressionBudget{}
	clause := " FOR SHARE"
	if lock {
		clause = " FOR UPDATE"
	}
	e := c.tx.QueryRow(c.ctx, `SELECT budget_key,vector_digest,configuration,COALESCE(blocked,''),checkouts,used,reserved,last_seq FROM work_regression_budgets WHERE group_id=$1`+clause, group).
		Scan(&b.key, &b.vector, &b.configuration, &b.blocked, &b.checkouts, &b.used, &b.reserved, &b.seq)
	if errors.Is(e, pgx.ErrNoRows) {
		return b, nil
	}
	if e != nil {
		return nil, e
	}
	return b, c.resample()
}
func (b *regressionBudget) project(out M) {
	out["used"], out["reserved"], out["remaining"], out["limit"], out["expected_seq"] = b.used, b.reserved, 3-b.used-b.reserved, 3, b.seq+1
}

type regressionManifest struct {
	ref, vector, key, configuration, digest string
	checkouts                               []M
	payload, display, service               M
	observed                                time.Time
}

func regressionVector(c *command, v *checkView, b *regressionBudget, immediate bool) (*regressionManifest, error) {
	g := v.g
	if !g.required || !v.bound || !v.allowed || !v.valid || g.ended != nil || v.conn == nil || !c.now.Before(v.until) || v.i.Frozen || v.i.ClosedAt != nil || c.mine(v.i, "L") == nil {
		return nil, fail(409, "execution_unavailable")
	}
	svc := v.cat.services[str(obj(g.settings, "service"), "provider_ref")]
	if !v.cat.checkServiceAdmitted(svc) {
		return nil, fail(409, "provider_unavailable")
	}
	type pair struct {
		repository int64
		branch     string
	}
	points := map[pair]M{}
	targets := []any{}
	observed := v.conn.verified.Add(120 * time.Second)
	for _, t := range v.targets {
		s := t.snapshot
		if v.fresh(c, t) != "current" || t.observed == nil || t.observation == "" || t.dirty != t.covered || t.digest == "" {
			return nil, fail(503, "observations_unavailable")
		}
		if s["checks"] != "passed" || s["state"] != "merged" || s["reachable"] != true || !checkSHA.MatchString(str(s, "head")) || s["head"] != s["checked_commit"] || !checkSHA.MatchString(str(s, "merge_commit")) || !checkSHA.MatchString(str(s, "base_commit")) {
			return nil, fail(409, "requirements_changed")
		}
		observed = checkEarlier(observed, t.observed.Add(120*time.Second))
		key := pair{t.repo, t.branch}
		entry := points[key]
		if entry == nil {
			entry = M{"repository": t.repo, "branch": t.branch, "commit": s["base_commit"], "alias": str(v.cat.targets[t.ref], "alias"), "extra_commits": false}
			points[key] = entry
		}
		if entry["commit"] != s["base_commit"] {
			return nil, fail(409, "checkout_inconsistent")
		}
		if s["base_commit"] != s["merge_commit"] {
			entry["extra_commits"] = true
		}
		targets = append(targets, []any{t.id, t.generation, t.observation, t.evidence, t.digest})
	}
	if immediate && (!c.now.Before(observed) || !checkRecent(c.now, v.conn.verified, 120*time.Second)) {
		return nil, fail(503, "observations_unavailable")
	}
	checkouts := make([]M, 0, len(points))
	for _, entry := range points {
		checkouts = append(checkouts, entry)
	}
	sort.Slice(checkouts, func(i, j int) bool {
		a, z := num(checkouts[i], "repository"), num(checkouts[j], "repository")
		if a == z {
			return str(checkouts[i], "branch") < str(checkouts[j], "branch")
		}
		return a < z
	})
	vector := []M{}
	public := []M{}
	for n, entry := range checkouts {
		vector = append(vector, checkSubset(entry, "repository", "branch", "commit"))
		if n < len(b.checkouts) {
			entry["alias"] = b.checkouts[n]["alias"]
		}
		public = append(public, checkSubset(entry, "alias", "branch", "commit", "extra_commits"))
	}
	vectorDigest := c.digest("regression.vector", vector)
	key := c.digest("regression.budget", []any{g.item, g.policy, vectorDigest, svc["configuration"]})
	if b.key != "" && (b.key != key || b.vector != vectorDigest || b.configuration != str(svc, "configuration") || !bytes.Equal(canonical(b.checkouts), canonical(checkouts))) {
		return nil, fail(409, "checkout_changed")
	}
	payload := checkSubset(svc, "configuration", "environment", "suites", "max_cost", "currency", "payer", "provider_ref", "isolation")
	payload["checkouts"] = checkouts
	display := checkSubset(svc, "configuration", "environment", "suites", "max_cost", "currency", "payer")
	display["checkouts"], display["provider"], display["disclosure"] = public, svc["label"], checkSubset(v.cat.disclosures[str(obj(g.settings, "disclosure"), "disclosure_ref")], "disclosure_ref", "label", "fields")
	digest := c.digest("regression.dependencies", []any{g.item, g.policy, g.settings, g.lead, g.bindingEpoch, g.binding, targets})
	ref := c.digest("regression.manifest", []any{g.id, digest, payload})
	return &regressionManifest{ref: ref, digest: digest, key: key, vector: vectorDigest, configuration: str(svc, "configuration"), checkouts: checkouts, payload: payload, display: display, service: svc, observed: observed}, nil
}

type regressionPlanning struct {
	selected, optional []string
	authors            int
	scope, ref         string
	hard, expires      time.Time
}

func regressionInclude(s string) ([]string, error) {
	if s == "" {
		return []string{}, nil
	}
	keys := strings.Split(s, ",")
	seen := map[string]bool{}
	if len(keys) > 10 {
		return nil, fail(422, "invalid_parts")
	}
	for _, v := range keys {
		if !isID(v) || seen[v] {
			return nil, fail(422, "invalid_parts")
		}
		seen[v] = true
	}
	return keys, nil
}
func regressionPlanningRead(c *command, v *checkView, optional []string) (*regressionPlanning, error) {
	p := &regressionPlanning{optional: optional, selected: []string{}, hard: v.until}
	i := v.i
	if i.BodyUntil != nil {
		p.hard = checkEarlier(p.hard, *i.BodyUntil)
	}
	source := []any{}
	authors := []any{}
	wants := map[string]bool{}
	for _, part := range optional {
		wants[part] = true
	}
	seats, e := partsSeats(c, i.ID)
	if e != nil {
		return nil, e
	}
	known := map[string]bool{}
	seen := map[string]bool{}
	for _, seat := range seats {
		if !seat.Required {
			known[seat.ID] = true
		}
	}
	for _, part := range optional {
		if !known[part] {
			return nil, fail(422, "invalid_parts")
		}
	}
	if len(seats) > 0 && c.feature("parts") == "disabled" {
		return nil, fail(409, "parts_unavailable")
	}
	for _, seat := range seats {
		if !seat.Required && !wants[seat.ID] {
			continue
		}
		if len(p.selected) >= 10 || seat.ChildID == "" || seat.Coordinator != v.g.lead || seat.Progress != "accepted" {
			return nil, fail(409, "sources_unavailable")
		}
		if len(p.selected) == 0 {
			if e = c.reviewRoster(i); e != nil {
				return nil, e
			}
		}
		child, e := c.item(seat.ChildID)
		if e != nil {
			return nil, e
		}
		if child.cleared(c.now) || child.Frozen {
			return nil, fail(409, "sources_unavailable")
		}
		candidate, e := partsSource(c, seat.ChildID)
		if e != nil {
			return nil, e
		}
		if candidate == nil || candidate.status != "accepted" || candidate.bodyUntil == nil || !c.now.Before(*candidate.bodyUntil) {
			return nil, fail(409, "sources_unavailable")
		}
		for _, slot := range i.slots()[1:] {
			reviewer := i.seat(slot)
			if reviewer == nil || reviewer.UserID == candidate.authorID {
				return nil, fail(409, "role_conflict")
			}
		}
		p.hard = checkEarlier(p.hard, *candidate.bodyUntil)
		source = append(source, []any{seat.ID, seat.Generation, seat.ChildID, seat.Coordinator, candidate.id, candidate.version, candidate.ref, candidate.authorTerm, candidate.epoch, candidate.bodyUntil.UnixMicro()})
		if !seen[candidate.authorID] {
			seen[candidate.authorID] = true
			authors = append(authors, []any{candidate.authorID, candidate.epoch})
		}
		p.selected = append(p.selected, seat.ID)
	}
	p.authors = len(authors)
	required, e := fileRequirements(i.Brief, i.Extensions)
	if e != nil {
		return nil, e
	}
	files := []any{}
	if len(required) > 0 {
		if c.feature("files") == "disabled" {
			return nil, fail(409, "files_unavailable")
		}
		available, e := fileRows(c, `WHERE f.item_id=$1 AND f.lead_term=$2 AND f.target_version=$3 AND f.status='ready' AND f.released_at IS NULL
 ORDER BY f.criterion_id,f.ready_until DESC,f.id FOR SHARE OF f`, i.ID, v.g.lead, i.NextVersion)
		if e != nil {
			return nil, e
		}
		for _, file := range available {
			if required[file.CriterionID] < 1 || file.stage(c.now) != "ready" || file.availability(c.now) != "available" {
				continue
			}
			files = append(files, []any{file.ID, file.Version, file.Generation, file.AvailabilityVersion, file.CriterionID, file.ReadyUntil.UnixMicro(), file.ExpiresAt.UnixMicro()})
			p.hard = checkEarlier(p.hard, checkEarlier(*file.ReadyUntil, file.ExpiresAt))
			required[file.CriterionID]--
		}
		for _, n := range required {
			if n > 0 {
				return nil, fail(409, "files_unavailable")
			}
		}
	}
	if e = c.resample(); e != nil {
		return nil, e
	}
	if p.hard.IsZero() || !c.now.Before(p.hard) {
		return nil, fail(409, "sources_unavailable")
	}
	p.scope = c.digest("regression.plan.sources", []any{v.g.item, v.g.id, v.g.lead, v.g.bindingEpoch, source, authors, files, p.hard.UnixMicro()})
	return p, nil
}

func regressionPlan(c *command, v *checkView, b *regressionBudget, m *regressionManifest, provided string) (*regressionPlanning, error) {
	issued := c.now
	parts := c.query.Get("include_parts")
	var raw string
	var signature string
	if provided != "" {
		var ok bool
		raw, signature, ok = strings.Cut(provided, ".")
		if !ok || len(raw) > 1024 {
			return nil, fail(422, "invalid_plan")
		}
		payload, e := base64.RawURLEncoding.DecodeString(raw)
		if e != nil {
			return nil, fail(422, "invalid_plan")
		}
		data, e := decodeObject(payload)
		if e != nil || !exact(data, "at", "parts") || num(data, "at") <= 0 {
			return nil, fail(422, "invalid_plan")
		}
		issued = time.UnixMicro(num(data, "at")).UTC()
		parts = str(data, "parts")
	} else {
		raw = base64.RawURLEncoding.EncodeToString(canonical(M{"at": issued.UnixMicro(), "parts": parts}))
	}
	generation, e := checkGeneration(c, true)
	if e != nil {
		return nil, e
	}
	optional, e := regressionInclude(parts)
	if e != nil {
		return nil, e
	}
	p, e := regressionPlanningRead(c, v, optional)
	if e != nil {
		return nil, e
	}
	p.expires = checkEarlier(p.hard, issued.Add(10*time.Minute))
	token := c.digest("regression.plan", []any{c.actor, c.epoch, generation, v.g.lead, v.g.id, v.g.revision, b.seq + 1, p.scope, m.ref, raw, checkFrozenService(m.service)})
	if provided != "" && !hmac.Equal([]byte(token), []byte(signature)) {
		return nil, fail(409, "planning_changed")
	}
	if c.now.Before(issued) || !c.now.Before(p.expires) {
		return nil, fail(410, "planning_expired")
	}
	p.ref = raw + "." + token
	return p, nil
}

func (p *regressionPlanning) snapshot() M {
	return M{"selected_parts": p.selected, "optional_parts": p.optional, "scope": p.scope, "authors": p.authors}
}

func regressionSelected(c *command, v *checkView, saved M) ([]string, error) {
	if list(saved, "optional_parts") == nil || list(saved, "selected_parts") == nil {
		return nil, fail(409, "planning_changed")
	}
	parts := []string{}
	for _, raw := range list(saved, "optional_parts") {
		part, ok := raw.(string)
		if !ok || !isID(part) {
			return nil, fail(409, "planning_changed")
		}
		parts = append(parts, part)
	}
	p, e := regressionPlanningRead(c, v, parts)
	if e != nil {
		return nil, e
	}
	if !bytes.Equal(canonical(p.snapshot()), canonical(checkSubset(saved, "scope", "selected_parts", "optional_parts", "authors"))) {
		return nil, fail(409, "planning_changed")
	}
	return p.selected, nil
}
