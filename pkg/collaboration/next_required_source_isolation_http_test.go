package collaboration_test

import (
	"maps"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextRequiredIndependentProofHTTP(t *testing.T) {
	ext, ledger := newRequiredLedger(t, 1)
	services := ext.lab.registry["services"].([]reviewJSON)
	local := maps.Clone(services[0])
	local["scope"] = ""
	local["provider_ref"] = uuid.NewString()
	for _, key := range []string{"admission_ref", "create_first_ref", "seal_first_ref"} {
		local[key] = uuid.NewString()
	}
	ext.lab.registry["services"] = append(services, local)
	install := ext.lab.registry["installations"].([]reviewJSON)[0]
	install["services"] = []string{ext.lab.service, local["provider_ref"].(string)}
	ext.lab.save()
	ledger.set(1, 0, 0, true, []reviewJSON{})
	ext.ready()
	require.NoError(t, ext.drainProofs())
	scope := "external:" + ledger.scope
	probe := *ext.reviewProbe
	probe.term = maps.Clone(probe.term)
	ext.lab.service = local["provider_ref"].(string)
	lcl := &requiredJourney{reviewProbe: &probe, lab: ext.lab, seats: 1, ownerConnection: ext.ownerConnection}
	lcl.ready()
	ext.count(1, "SELECT count(*) FROM work_proof_dependencies WHERE proof_ref=$1 AND scope_id=$2", ext.proof, scope)
	ext.count(0, "SELECT count(*) FROM work_proof_dependencies WHERE proof_ref=$1 AND scope_id LIKE 'external:%'", lcl.proof)
	ext.count(2, "SELECT count(*) FROM work_proof_dependencies WHERE proof_ref=$1 AND scope_id LIKE 'local:%'", lcl.proof)
	blocked, allowed := ext.proofOperation("single"), lcl.proofOperation("single")
	sealed, free := ext.check(blocked.kind, ext.requiredTicket(blocked), 201), lcl.check(allowed.kind, lcl.requiredTicket(allowed), 201)
	refresh := func() {
		t.Helper()
		ext.exec("UPDATE work_proof_sources SET next_check_at=clock_timestamp() WHERE scope_id=$1", scope)
	}
	ledger.set(1, 0, 2, false, []reviewJSON{})
	refresh()
	require.ErrorContains(t, ext.drainProofs(), "proof_unavailable")
	ext.count(1, "SELECT count(*) FROM work_proof_sources WHERE scope_id=$1 AND gaps AND contiguous_seq=0 AND covered_through>clock_timestamp()-interval '300 seconds'", scope)
	barrier := make(chan struct{})
	rejected, accepted := make(chan reviewResponse, 1), make(chan reviewResponse, 1)
	go func() { <-barrier; rejected <- ext.requiredSend(0, blocked, sealed) }()
	go func() { <-barrier; accepted <- lcl.requiredSend(1, allowed, free) }()
	close(barrier)
	denied, permitted := <-rejected, <-accepted
	ext.check("external withheld", denied, 503)
	lcl.check("local committed", permitted, 200)
	noted := func(j *requiredJourney, tk reviewJSON, state string) {
		t.Helper()
		view := j.requiredGet("R1", "/operations/"+tk["op_ref"].(string), 200)
		require.Equal(t, state, view["state"])
		require.NotContains(t, view, "key")
	}
	noted(ext, sealed, "open")
	noted(lcl, free, "committed")
	ext.count(0, "SELECT count(*) FROM work_decisions WHERE item_id=$1", ext.item)
	ext.count(0, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND closed_at IS NOT NULL", ext.item)
	lcl.count(1, "SELECT count(*) FROM work_decisions WHERE item_id=$1", lcl.item)
	ext.check("incomplete baseline", ext.requiredSend(1, blocked, sealed), 503)
	t.Log("fresh_but_gapped=true dependent=503 repeat=503 dependent_ticket=open local=200 local_ticket=committed decisions=0,1")
	ledger.set(1, 0, 0, true, []reviewJSON{})
	refresh()
	require.NoError(t, ext.drainProofs())
	ext.count(1, "SELECT count(*) FROM work_proof_sources WHERE scope_id=$1 AND NOT gaps AND contiguous_seq=0", scope)
	ext.check("after complete baseline", ext.requiredSend(0, blocked, sealed), 200)
	ext.check("same receipt", ext.requiredSend(1, blocked, sealed), 200)
	noted(ext, sealed, "committed")
	for _, j := range []*requiredJourney{ext, lcl} {
		j.count(1, "SELECT count(*) FROM work_decisions WHERE item_id=$1", j.item)
		j.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='accepted' AND closed_at IS NOT NULL", j.item)
	}
	t.Log("restored=200 replay=200 same_ticket=committed decisions=1,1 accepted=1,1")
}
