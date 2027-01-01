package collaboration

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

const requiredFeature = "required_checks"

type requiredContext struct {
	action, itemID, group, ref, run, binding     string
	projection                                   M
	scopes                                       []string
	ended, observedUntil, expires, materialUntil time.Time
	files                                        []*fileRecord
	frozen                                       bool
	hardUntil                                    time.Time
	originalKind                                 string
	originalMetadata                             M
	generations                                  string
}

func (r *requiredContext) canDeliver(now time.Time) error {
	if r.ended.IsZero() || r.ended.After(now) || r.expires.IsZero() || r.observedUntil.IsZero() || now.IsZero() {
		return fail(503, "proof_unavailable")
	}
	if !now.Before(r.ended.Add(day)) || !now.Before(r.expires) || !r.materialUntil.IsZero() && !now.Before(r.materialUntil) {
		return fail(410, "proof_expired")
	}
	if !now.Before(r.observedUntil) {
		return fail(503, "proof_unavailable")
	}
	return nil
}

func requiredCovered(now, covered, observed time.Time, gaps bool) bool {
	return !gaps && !covered.IsZero() && !covered.After(observed) && !observed.After(now) && now.Before(covered.Add(300*time.Second))
}

func requiredProjection(proof M, version int64) (M, error) {
	invalid := fail(409, "proof_incomplete")
	if !exact(proof, "schema", "policy_ref", "policy_version", "execution_ref", "manifest_ref", "checkouts", "environment", "suites", "result", "disclosure_ref", "gaps") ||
		version <= 0 || str(proof, "schema") != "proof_projection_v1" || !isID(str(proof, "policy_ref")) || num(proof, "policy_version") < 1 ||
		!opaquePattern.MatchString(str(proof, "execution_ref")) || !opaquePattern.MatchString(str(proof, "manifest_ref")) ||
		!validText(str(proof, "environment"), 256) || str(proof, "result") != "passed" || !isID(str(proof, "disclosure_ref")) {
		return nil, invalid
	}
	checkouts := list(proof, "checkouts")
	if len(checkouts) == 0 || len(checkouts) > 8 || len(list(proof, "suites")) == 0 || list(proof, "gaps") == nil {
		return nil, invalid
	}
	for _, raw := range checkouts {
		checkout, _ := raw.(M)
		if !exact(checkout, "alias", "branch", "commit") || !validText(str(checkout, "alias"), 256) || !validText(str(checkout, "branch"), 256) || !opaquePattern.MatchString(str(checkout, "commit")) {
			return nil, invalid
		}
	}
	for _, key := range []string{"suites", "gaps"} {
		seen := map[string]bool{}
		for _, entry := range list(proof, key) {
			s, _ := entry.(string)
			if !validText(s, 256) || seen[s] {
				return nil, invalid
			}
			seen[s] = true
		}
	}
	out := maps.Clone(proof)
	out["version_alias"] = "v" + strconv.FormatInt(version, 10)
	return out, nil
}

func requiredInstalled(c *command) (bool, error) {
	var installed, expected bool
	err := c.tx.QueryRow(c.ctx, "SELECT to_regclass('public.work_required_items') IS NOT NULL,to_regclass('public.work_delivery_attestations') IS NOT NULL").Scan(&installed, &expected)
	if err == nil && installed != expected {
		return false, fail(503, "required_unavailable")
	}
	return installed, err
}

func requiredMarker(c *command, itemID string) (string, error) {
	ok, err := requiredInstalled(c)
	if err != nil || !ok {
		return "", err
	}
	var marker, actual string
	err = c.tx.QueryRow(c.ctx, `SELECT COALESCE((SELECT group_id::text FROM work_required_items WHERE item_id=$1),''),
  COALESCE((SELECT id::text FROM work_check_groups WHERE item_id=$1 AND required),'')`, itemID).Scan(&marker, &actual)
	if err != nil {
		return "", err
	}
	if marker != actual {
		return "", fail(503, "required_unavailable")
	}
	return marker, nil
}

func requiredLegacyGuard(c *command, i *item, action string) error {
	group, err := requiredMarker(c, i.ID)
	if err != nil {
		return err
	}
	if group == "" {
		if c.required != nil {
			return fail(409, "required_mismatch")
		}
		return nil
	}
	r := c.required
	if r == nil || c.realm != "next" || r.itemID != i.ID || r.group != group || r.action != action {
		return fail(409, "required_checks")
	}
	return nil
}

func requiredItem(c *command, itemID, role string) (*item, string, error) {
	i, err := c.myItem(itemID)
	if err != nil {
		return nil, "", err
	}
	term := c.mine(i, role)
	if i.cleared(c.now) || term == nil || c.termID != "" && c.termID != term.ID {
		return nil, "", fail(404, "unavailable")
	}
	group, err := requiredMarker(c, i.ID)
	if err != nil {
		return nil, "", err
	}
	if group == "" {
		return nil, "", fail(404, "unavailable")
	}
	c.bind(i.ID, term.ID)
	return i, group, nil
}

func requiredOriginal(c *command, kind string, input M, condition string, execute func(*command) (M, error)) (M, error) {
	a := actions[kind]
	if !c.enabled(a) {
		return nil, fail(409, "required_unavailable")
	}
	oldKind, oldAction, oldInput, oldCondition := c.kind, c.action, c.input, c.condition
	defer func() { c.kind, c.action, c.input, c.condition = oldKind, oldAction, oldInput, oldCondition }()
	c.kind, c.action, c.input, c.condition = kind, a, input, condition
	if err := c.commandShape(); err != nil {
		return nil, err
	}
	if guard := guards[kind]; guard != nil {
		if err := guard(c, nil); err != nil {
			return nil, err
		}
	}
	out, err := execute(c)
	if err != nil {
		return nil, err
	}
	if c.required != nil {
		c.required.originalKind = kind
		c.required.originalMetadata = out
	}
	if err = c.charge(); err != nil {
		return nil, err
	}
	return out, nil
}

func requiredGenerations(c *command) (string, error) {
	if c.nextState == nil || !c.nextState.coherent || !c.nextState.eligible {
		return "", fail(503, "required_unavailable")
	}
	return c.digest("required.generations", []any{c.actor, c.modeEpoch, c.nextGenerations(requiredFeature)}), nil
}

func (r *requiredContext) seal(c *command, i *item) string {
	return c.digest("required.binding.v1", []any{i.ID, r.group, r.run, r.ref, r.scopes, r.projection})
}

func (r *requiredContext) useProof(c *command, i *item) error {
	if !isID(r.ref) {
		return fail(422, "invalid_proof")
	}
	p, err := nextExecutionProof(c, i, r.ref)
	if err != nil {
		return err
	}
	if str(p, "group_id") != r.group || !isID(str(p, "run_ref")) {
		return fail(409, "proof_mismatch")
	}
	r.run = str(p, "run_ref")
	r.projection, err = requiredProjection(obj(p, "projection"), i.NextVersion)
	if err != nil {
		return err
	}
	r.ended, _ = p["ended_at"].(time.Time)
	r.observedUntil, _ = p["observed_until"].(time.Time)
	r.expires, _ = p["expires_at"].(time.Time)
	r.scopes, _ = p["dependencies"].([]string)
	r.scopes = slices.Clone(r.scopes)
	slices.Sort(r.scopes)
	if len(r.scopes) < 2 || !slices.Contains(r.scopes, "local:proof:"+r.ref) || !slices.Contains(r.scopes, "local:disclosure:"+str(r.projection, "disclosure_ref")) {
		return fail(503, "proof_unavailable")
	}
	r.binding = r.seal(c, i)
	return r.check(c, i)
}

func (r *requiredContext) check(c *command, i *item) error {
	state, err := requiredProofState(c, r.ref, r.scopes, true)
	if err != nil {
		return err
	}
	if state == "invalid" {
		if i.State == "review" {
			if err = c.normalize(i); err != nil {
				return err
			}
			if c.normalized {
				return errNormalized
			}
		}
		return fail(409, "proof_revoked")
	}
	if state != "ok" {
		return fail(503, "proof_unavailable")
	}
	if !r.frozen {
		if err = r.canDeliver(c.now); err != nil {
			return err
		}
	}
	if i.cleared(c.now) || i.Frozen {
		return fail(409, "required_unavailable")
	}
	if len(r.files) > 0 {
		probe := *c
		probe.kind = r.action
		for _, f := range r.files {
			read, checkErr := fileAccessObject(&probe, f, -1)
			if checkErr != nil {
				return checkErr
			}
			if !c.now.Before(f.ExpiresAt) {
				return fail(409, "file_unavailable")
			}
			if !read.proof.covers(f, c.now) {
				return fail(503, "file_storage_unavailable")
			}
		}
	}
	return nil
}

func (r *requiredContext) agreeBinding(ref string, m M, scopes []string) bool {
	return ref == r.ref && bytes.Equal(canonical(r.projection), canonical(m)) && slices.Equal(scopes, r.scopes)
}

func requiredGroupForItem(c *command, i *item) (string, error) {
	group, err := requiredMarker(c, i.ID)
	if err != nil {
		return "", err
	}
	if group == "" {
		return "", fail(404, "unavailable")
	}
	return group, nil
}

func requiredForDraft(c *command) (*item, string, error) {
	draft := str(c.target, "draft_id")
	if !isID(draft) {
		return nil, "", fail(404, "unavailable")
	}
	var itemID, lead string
	if err := c.tx.QueryRow(c.ctx, `SELECT item_id::text,lead_term::text FROM work_protected_assemblies WHERE draft_id=$1`, draft).Scan(&itemID, &lead); err != nil {
		return nil, "", err
	}
	i, group, err := requiredItem(c, itemID, "L")
	if err != nil {
		return nil, "", err
	}
	if c.termID != lead {
		return nil, "", fail(404, "unavailable")
	}
	return i, group, nil
}

func requiredScope(c *command) (*item, string, error) {
	switch c.kind {
	case "required.recheck", "required.bind":
		group := str(c.target, "group_id")
		if !isID(group) {
			return nil, "", fail(404, "unavailable")
		}
		itemID, _, err := nextRequiredGroupItem(c, group)
		if err != nil {
			return nil, "", err
		}
		i, current, err := requiredItem(c, itemID, "L")
		if err != nil {
			return nil, "", err
		}
		if group != current {
			return nil, "", fail(404, "unavailable")
		}
		return i, current, nil
	case "required.edit", "required.consent":
		return requiredForDraft(c)
	}
	return requiredItem(c, str(c.target, "item_id"), "L")
}

func requiredGuard(c *command, result M) error {
	switch c.kind {
	case "required.policy", "required.publish":
		if err := ownerGuard(c, result); err != nil {
			return err
		}
		if result == nil && len(c.input) > 0 && obj(c.input, "publication") == nil {
			return fail(422, "invalid_publication")
		}
		return nil
	case "required.eligibility", "required.take":
		i, o, err := c.getOffer(str(c.target, "offer_id"))
		if err != nil {
			return err
		}
		if o.Applicant != c.actor || o.Epoch != c.epoch || o.Slot != "L" || i.cleared(c.now) {
			return fail(404, "unavailable")
		}
		if result != nil && c.kind == "required.take" {
			t := c.mine(i, "L")
			if t == nil || t.ID != str(result, "term_id") || str(result, "item_id") != i.ID {
				return fail(404, "unavailable")
			}
			c.bind(i.ID, t.ID)
			return nil
		}
		if o.Stage != "verified" || o.ClosedAt != nil {
			return fail(404, "unavailable")
		}
		if err = c.checkOffer(i, o); err != nil {
			return err
		}
		if _, err = requiredGroupForItem(c, i); err != nil {
			return err
		}
		c.bind(i.ID, "")
		return nil
	case "required.decide", "required.vote":
		i, err := c.myItem(str(c.target, "item_id"))
		if err != nil {
			return err
		}
		if i.cleared(c.now) {
			return fail(404, "unavailable")
		}
		q, err := c.reviewLookup(i, c.target, false)
		if err != nil {
			return err
		}
		if !q.canDecide() || c.termID != "" && q.myTerm != c.termID {
			return fail(404, "unavailable")
		}
		if _, err = requiredGroupForItem(c, i); err != nil {
			return err
		}
		c.bind(i.ID, q.myTerm)
		return nil
	}
	i, _, err := requiredScope(c)
	if err != nil {
		return err
	}
	if result != nil && c.kind == "required.submit" {
		ok, err := c.visibleDelivery(i, str(result, "delivery_id"))
		if err != nil {
			return err
		}
		if !ok {
			return fail(404, "unavailable")
		}
	}
	return nil
}

func requiredAction(c *command) (M, error) {
	if err := requiredGuard(c, nil); err != nil {
		return nil, err
	}
	switch c.kind {
	case "required.policy", "required.publish":
		return requiredPublish(c)
	case "required.eligibility", "required.take", "required.recheck", "required.bind":
		return requiredEligibility(c)
	case "required.assembly", "required.edit", "required.consent":
		return requiredAssembly(c)
	case "required.preview", "required.submit":
		return requiredDelivery(c)
	case "required.decide", "required.vote":
		return requiredDecision(c)
	}
	return nil, fail(404, "unavailable")
}

func init() {
	for _, name := range []string{"policy", "publish", "eligibility", "take", "recheck", "bind", "assembly", "edit", "consent", "preview", "submit", "decide", "vote"} {
		nextAction("required."+name, requiredAction, requiredGuard)
	}
	nextRead("/offers/:offer_id/requirements", "", requiredOfferRead)
	nextRead("/assemblies/:draft_id", requiredFeature, requiredAssemblyRead)
	nextRead("/inclusions/:inclusion_id/requirements", "", requiredInclusionRead)
	for _, name := range []string{"assembly", "edit", "consent", "preview", "submit", "decide", "vote"} {
		nextPreflight("required."+name, requiredFilePreflight)
	}
	deskReviewDetail(requiredReviewDetail)
	deskReviewStatus(requiredReviewStatus)
	nextStart(requiredSourceWorker)
	nextTick(requiredTick)
	nextIssued("required.consent", requiredConsentAdmission)
	nextFinal(requiredFinal)
	onChange(requiredChange)
}

func requiredTag(prefix string, revision int64) string { return fmt.Sprintf("%s%d", prefix, revision) }
func requiredAbsent(err error) bool                    { return errors.Is(err, pgx.ErrNoRows) }
