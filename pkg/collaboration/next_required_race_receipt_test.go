package collaboration_test

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextRequiredRaceReceipt(t *testing.T) {
	const op = "same-operation"
	rejected := func(status int, code string, reason any) reviewResponse {
		return reviewResponse{status, reviewJSON{"error": reviewJSON{"code": code, "details": reviewJSON{"reason": reason, "ticket_state": "rejected"}}}}
	}
	for _, which := range []string{"submit", "single", "nonfinal", "last", "changes"} {
		status, wrongStatus, kind, result := 200, 201, "required.vote", reviewJSON{"recorded": true}
		switch which {
		case "submit":
			status, wrongStatus, kind, result = 201, 200, "required.submit", reviewJSON{"delivery_id": "delivery", "receipt_ref": "receipt", "version": float64(1)}
		case "single":
			kind, result = "required.decide", reviewJSON{"decision_ref": "decision", "outcome": "accepted"}
		}
		body := reviewJSON{"op_ref": op, "state": "committed", "kind": kind, "status": float64(status), "result": result}
		success := reviewResponse{status, body}
		require.Equal(t, "ok", requiredRaceReason(which, op, success))
		require.Empty(t, requiredRaceReason("other", op, success))
		require.Empty(t, requiredRaceReason(which, "other", success))
		require.Empty(t, requiredRaceReason(which, op, reviewResponse{wrongStatus, body}))
		for key, value := range (reviewJSON{"op_ref": "", "state": "open", "kind": "required.preview", "status": float64(wrongStatus), "result": reviewJSON{}, "error": reviewJSON{}}) {
			original := body[key]
			body[key] = value
			require.Empty(t, requiredRaceReason(which, op, success))
			if original == nil {
				delete(body, key)
			} else {
				body[key] = original
			}
		}
		require.Equal(t, "proof_revoked", requiredRaceReason(which, op, rejected(409, "conflict", "proof_revoked")))
		review := rejected(409, "conflict", "review_closed")
		if which == "submit" {
			require.Empty(t, requiredRaceReason(which, op, review))
		} else {
			require.Equal(t, "review_closed", requiredRaceReason(which, op, review))
		}
		for _, invalid := range []reviewResponse{
			{409, nil}, {409, reviewJSON{"error": "conflict"}}, {409, reviewJSON{"error": reviewJSON{"code": "conflict"}}},
			rejected(409, "conflict", "key_conflict"), rejected(409, "conflict", "generation_changed"),
			rejected(409, "gone", "proof_revoked"), rejected(409, "conflict", "proof_revoked\n"), rejected(409, "conflict", 10),
			rejected(410, "gone", "expired"), rejected(410, "gone", "proof_revoked"), rejected(503, "unavailable", "proof_unavailable"),
		} {
			require.Empty(t, requiredRaceReason(which, op, invalid))
		}
	}
}

func requiredRaceReason(which, op string, response reviewResponse) string {
	status, kind := 200, "required.vote"
	switch which {
	case "submit":
		status, kind = 201, "required.submit"
	case "single":
		kind = "required.decide"
	case "nonfinal", "last", "changes":
	default:
		return ""
	}
	body := response.body
	if response.status == 409 {
		failure, _ := body["error"].(reviewJSON)
		details, _ := failure["details"].(reviewJSON)
		reason, _ := details["reason"].(string)
		if failure["code"] == "conflict" && details["ticket_state"] == "rejected" && body["result"] == nil &&
			(reason == "proof_revoked" || which != "submit" && reason == "review_closed") {
			return reason
		}
		return ""
	}
	if response.status != status || body["error"] != nil || op == "" || body["op_ref"] != op ||
		body["state"] != "committed" || body["kind"] != kind || body["status"] != float64(status) {
		return ""
	}
	result, _ := body["result"].(reviewJSON)
	switch which {
	case "submit":
		delivery, _ := result["delivery_id"].(string)
		receipt, _ := result["receipt_ref"].(string)
		if delivery == "" || receipt == "" || result["version"] != float64(1) {
			return ""
		}
	case "single":
		decision, _ := result["decision_ref"].(string)
		if decision == "" || result["outcome"] != "accepted" {
			return ""
		}
	default:
		if result["recorded"] != true {
			return ""
		}
	}
	return "ok"
}

func (j *requiredJourney) finishRequiredRace(which, op, scope string, response reviewResponse) string {
	j.t.Helper()
	reason := requiredRaceReason(which, op, response)
	require.NotEmpty(j.t, reason, "unexpected %s response status=%d", which, response.status)
	ok := reason == "ok"
	j.assertRevocation(which, ok, scope)
	if ok {
		j.count(1, "SELECT count(*) FROM work_next_operations WHERE op_ref=$1 AND state='committed' AND status=$2 AND item_id=$3", op, response.status, j.item)
	} else {
		j.count(1, "SELECT count(*) FROM work_next_operations WHERE op_ref=$1 AND state='rejected' AND status=$2 AND reason=$3", op, response.status, reason)
	}
	if which == "submit" && !ok {
		j.count(0, "SELECT count(*) FROM work_reviews WHERE item_id=$1", j.item)
		j.count(0, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1", j.item)
	} else {
		j.count(1, "SELECT count(*) FROM work_delivery_attestations WHERE item_id=$1 AND proof_ref=$2 AND version=1", j.item, j.proof)
	}
	ballots := 0
	if which == "last" {
		j.count(1, "SELECT count(*) FROM work_required_ballots WHERE item_id=$1 AND term_id=$2 AND vote_id IS NOT NULL", j.item, j.term["R1"])
		ballots++
	}
	if ok && which != "submit" {
		voter := "R1"
		if which == "last" {
			voter = "R2"
		}
		j.count(1, "SELECT count(*) FROM work_required_ballots WHERE item_id=$1 AND term_id=$2 AND (decision_id IS NOT NULL)=$3", j.item, j.term[voter], which == "single")
		ballots++
	}
	j.count(ballots, "SELECT count(*) FROM work_required_ballots WHERE item_id=$1", j.item)
	item := j.get("O", j.path, 200)
	if item["state"] != "accepted" {
		j.write(reviewWrite{"O", "item.cancel", j.path + "/cancel", item["revision"].(string), reviewJSON{"item_id": j.item}, reviewJSON{"owner_term": j.term["O"], "reason_code": "no_longer_needed"}}, 200)
	}
	j.count(1, "SELECT count(*) FROM work_check_groups WHERE item_id=$1 AND ended_at IS NOT NULL", j.item)
	return reason
}
