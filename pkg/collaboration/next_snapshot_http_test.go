package collaboration_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

const shareOriginal = "甲\ne\u0301👩‍💻乙秘密"
const shareVisible = "甲\n█👩‍💻乙█"

func (p *shareProbe) snapshotCandidate() reviewJSON {
	p.t.Helper()
	p.shareSession()
	p.toggleSource(true)
	turn := p.sendText(shareOriginal)
	row := p.only("O", "/snapshot-candidates")
	require.Equal(p.t, turn, row["source_ref"])
	return row
}

func snapshotDeclaration(row reviewJSON) reviewWrite {
	ref := row["source_ref"].(string)
	return reviewWrite{"O", "snapshot.declare", "/snapshot-sources/" + ref + "/declarations", row["T"].(string), reviewJSON{"source_ref": ref}, reviewJSON{"source_version": row["source_version"], "statement_ref": row["statement_ref"]}}
}

func snapshotWithdrawDeclaration(row reviewJSON) reviewWrite {
	ref := row["declaration_ref"].(string)
	return reviewWrite{"O", "snapshot.undeclare", "/snapshot-declarations/" + ref + "/revoke", row["T"].(string), reviewJSON{"declaration_ref": ref}, reviewJSON{}}
}

func (p *shareProbe) eligible() reviewJSON {
	p.t.Helper()
	p.actNext(snapshotDeclaration(p.snapshotCandidate()), 201)
	return p.only("O", "/snapshot-sources")
}

func shareTime(d time.Duration) string {
	return time.Now().UTC().Add(d).Truncate(time.Microsecond).Format(time.RFC3339Nano)
}

func snapshotIssue() reviewWrite {
	return reviewWrite{"O", "snapshot.issue", "/snapshot-invitations", "", reviewJSON{}, reviewJSON{"expires_at": shareTime(2 * time.Hour)}}
}

func snapshotApply(who string, issued reviewJSON) reviewWrite {
	return reviewWrite{who, "snapshot.apply", "/snapshot-invitations/apply", "", reviewJSON{}, reviewJSON{"invitation_code": issued["invitation_code"]}}
}

func (p *shareProbe) application(who string) reviewJSON {
	p.t.Helper()
	issued := p.actNext(snapshotIssue(), 201)
	applied := p.actNext(snapshotApply(who, issued), 200)
	ref := applied["application_ref"].(string)
	row := p.find("O", "/snapshot-invitations", "application_ref", ref)
	require.Equal(p.t, issued["invitation_id"], row["invitation_id"])
	require.Equal(p.t, "pending", row["state"])
	require.Equal(p.t, "Reviewer-"+who, row["applicant"].(reviewJSON)["display_name"])
	return row
}

func snapshotPreview(source, application reviewJSON) reviewWrite {
	return reviewWrite{"O", "snapshot.preview", "/snapshot-previews", "", reviewJSON{}, reviewJSON{
		"source_ref": source["source_ref"], "source_version": source["source_version"], "application_ref": application["application_ref"], "expires_at": nil,
		"selection": reviewJSON{"field": "message", "start": 0, "end": 9}, "mask": []any{reviewJSON{"start": 2, "end": 3}, reviewJSON{"start": 7, "end": 8}, reviewJSON{"start": 8, "end": 9}},
	}}
}

func snapshotCreate(preview reviewJSON) reviewWrite {
	return reviewWrite{"O", "snapshot.create", "/snapshots", "", reviewJSON{}, reviewJSON{"preview_ref": preview["preview_ref"]}}
}

func snapshotEnd(who, what string, row reviewJSON) reviewWrite {
	field, base := "snapshot_id", "/snapshots/"
	switch what {
	case "close":
		field, base = "invitation_id", "/snapshot-invitations/"
	case "withdraw":
		field, base = "application_ref", "/snapshot-applications/"
	}
	ref := row[field].(string)
	return reviewWrite{who, "snapshot." + what, base + ref + "/" + what, row["Y"].(string), reviewJSON{field: ref}, reviewJSON{}}
}

func (p *shareProbe) disclosed(source reviewJSON, who string) string {
	p.t.Helper()
	preview := p.actNext(snapshotPreview(source, p.application(who)), 201)
	return p.actNext(snapshotCreate(preview), 201)["snapshot_id"].(string)
}

func (p *shareProbe) assertHidden(who, sid string) {
	p.t.Helper()
	p.read(who, "/snapshots/"+sid, 404)
	for _, row := range p.rows(who, "/snapshots?direction=received") {
		require.NotEqual(p.t, sid, row.(reviewJSON)["snapshot_id"])
	}
}

func TestNextSnapshotHTTPDirectAndAdoptedProvenance(t *testing.T) {
	p := newShareProbe(t)
	p.shareSession()
	p.toggleSource(false)
	past := p.sendText("unlicensed historical turn")
	p.toggleSource(true)
	turn := p.sendText(shareOriginal)
	target := reviewJSON{"session_id": p.session}
	path := "/sessions/" + p.session
	p.sendTurn(reviewWrite{"O", "session.resend", path + "/turns/" + turn + "/resend", "", reviewJSON{"session_id": p.session, "turn_id": turn}, reviewJSON{}})
	invite := p.write(reviewWrite{"O", "session.invite", path + "/invitations", p.get("O", path, 200)["revision"].(string), target, reviewJSON{"role": "proposer", "share_history": true}}, 201)
	mid := invite["member_id"].(string)
	p.write(reviewWrite{"L", "session.apply", "/session-invitations/apply", "", reviewJSON{}, reviewJSON{"token": invite["fragment"]}}, 200)
	applicant := p.get("L", "/session-invitations", 200)["items"].([]any)[0].(reviewJSON)
	p.write(reviewWrite{"O", "session.confirm", path + "/members/" + mid + "/confirm", "G2", reviewJSON{"session_id": p.session, "member_id": mid}, reviewJSON{"share_history": true, "applicant_ref": applicant["applicant_ref"], "check_code": applicant["check_code"]}}, 200)
	body := reviewJSON{"member_id": mid, "text": "not authored by executor"}
	proposal := p.write(reviewWrite{"L", "session.propose", path + "/proposals", "", target, body}, 201)
	pid := proposal["proposal_id"].(string)
	p.sendTurn(reviewWrite{"O", "session.send", path + "/messages", "", target, reviewJSON{"text": "references another person's contribution", "reference": reviewJSON{"member_id": mid, "version": "Q1", "proposal_id": pid}}})
	adopted := p.sendTurn(reviewWrite{"O", "session.adopt", path + "/proposals/" + pid + "/adopt", "Q1", reviewJSON{"session_id": p.session, "proposal_id": pid}, body})
	row := p.only("O", "/snapshot-candidates")
	require.Equal(t, turn, row["source_ref"])
	require.Equal(t, "message", row["allowed_field"])
	require.Equal(t, float64(1), row["source_version"])
	require.NotContains(t, row, "text")
	require.Empty(t, p.rows("L", "/snapshot-candidates"))
	require.Empty(t, p.rows("O", "/snapshot-sources"))
	for _, invalid := range []string{adopted, past, uuid.NewString()} {
		cmd := snapshotDeclaration(row)
		cmd.target["source_ref"] = invalid
		cmd.path = "/snapshot-sources/" + invalid + "/declarations"
		p.actNext(cmd, 404)
	}
	wrong := snapshotDeclaration(row)
	wrong.input["statement_ref"] = uuid.NewString()
	p.noDisclosure(wrong, 409, 422)
	wrong = snapshotDeclaration(row)
	wrong.who = "L"
	p.actNext(wrong, 404)
	declaration := snapshotDeclaration(row)
	a, b := p.signed(declaration), p.signed(declaration)
	p.commit(declaration, a, 201)
	p.commit(declaration, b, 409)
	require.Empty(t, p.rows("O", "/snapshot-candidates"))
	source := p.only("O", "/snapshot-sources")
	require.Equal(t, "甲\né👩‍💻乙秘密", source["text"])
	p.count(1, "SELECT count(*) FROM work_source_rights WHERE author_id=$1", p.user["O"])
	p.count(1, "SELECT count(*) FROM work_source_declarations WHERE author_id=$1", p.user["O"])
	p.downRejected("128_work_snapshots_source")
	sid := p.disclosed(source, "outside")
	p.write(reviewWrite{"L", "session.leave", "/session-invitations/" + mid + "/leave", "G3", reviewJSON{"member_id": mid}, reviewJSON{}}, 200)
	require.Equal(t, shareVisible, p.read("outside", "/snapshots/"+sid, 200)["text"])
	declarationRow := p.only("O", "/snapshot-declarations")
	p.actNext(snapshotWithdrawDeclaration(declarationRow), 200)
	p.assertHidden("outside", sid)
	require.Empty(t, p.rows("O", "/snapshot-sources"))
	p.actNext(snapshotDeclaration(p.only("O", "/snapshot-candidates")), 201)
	p.assertHidden("outside", sid)
	p.count(0, "SELECT count(*) FROM work_share_snapshots WHERE id=$1 AND body IS NOT NULL", sid)
}

func TestNextSnapshotHTTPNeutralInvitationAndMinimalReceipts(t *testing.T) {
	p := newShareProbe(t)
	source := p.eligible()
	issue := snapshotIssue()
	ticket := p.signed(issue)
	issued := p.commit(issue, ticket, 201)
	code := issued["invitation_code"].(string)
	require.GreaterOrEqual(t, len(code), 32)
	require.NotContains(t, p.commit(issue, ticket, 200), "invitation_code")
	require.NotContains(t, reviewsWire(t, p.read("O", "/operations/"+ticket["op_ref"].(string), 200)), code)
	p.read("", "/snapshot-invitations", 401)
	require.Empty(t, p.rows("outside", "/snapshot-invitations"))
	p.noDisclosure(snapshotApply("O", issued), 404, 409, 422)
	results := p.raceNext(snapshotApply("outside", issued), snapshotApply("L", issued))
	recipient, other := "outside", "L"
	if results[1].status == 200 {
		recipient, other = other, recipient
	}
	mine := p.only(recipient, "/snapshot-applications")
	require.Equal(t, "pending", mine["state"])
	require.Empty(t, p.rows(other, "/snapshot-applications"))
	require.Empty(t, p.rows(recipient, "/snapshots?direction=received"))
	for _, forbidden := range []string{code, "secret", "秘密", "source_ref", "text", "agent_id", "turn_id", "snapshot_id", "session_id", "run_id"} {
		require.NotContains(t, reviewsWire(t, mine), forbidden)
	}
	owner := p.only("O", "/snapshot-invitations")
	require.Equal(t, mine["application_ref"], owner["application_ref"])
	require.Equal(t, mine["applicant"], owner["applicant"])
	p.noDisclosure(snapshotApply(other, issued), 404, 409)
	p.noDisclosure(snapshotEnd(other, "withdraw", mine), 404)
	p.noDisclosure(snapshotEnd(recipient, "close", owner), 404)
	pending := snapshotPreview(source, owner)
	pendingTicket := p.signed(pending)
	preview := p.commit(pending, pendingTicket, 201)
	display := preview["display"].(reviewJSON)
	require.Equal(t, shareVisible, display["text"])
	require.Equal(t, mine["applicant"], display["recipient"])
	require.NotContains(t, p.commit(pending, pendingTicket, 200), "display")
	require.NotContains(t, reviewsWire(t, p.read("O", "/operations/"+pendingTicket["op_ref"].(string), 200)), shareVisible)
	wrong := snapshotCreate(preview)
	wrong.who = recipient
	p.actNext(wrong, 404)
	second := p.actNext(pending, 201)
	result := p.raceNext(snapshotCreate(preview), snapshotCreate(second))
	winner := result[0]
	if winner.status != 201 {
		winner = result[1]
	}
	sid := winner.body["result"].(reviewJSON)["snapshot_id"].(string)
	p.count(1, "SELECT count(*) FROM work_share_snapshots WHERE id=$1 AND body=$2", sid, shareVisible)
	p.count(1, "SELECT count(*) FROM work_share_recipients WHERE snapshot_id=$1", sid)
	record := p.only(recipient, "/snapshots?direction=received")
	require.Equal(t, sid, record["snapshot_id"])
	require.NotContains(t, record, "text")
	detail := p.read(recipient, "/snapshots/"+sid, 200)
	require.Equal(t, shareVisible, detail["text"])
	for _, forbidden := range []string{"秘密", "selection", "mask", "source_ref", "source_version", "application_ref", "preview_ref", "invitation_id", "file_url", "session_id", "turn_id"} {
		require.NotContains(t, reviewsWire(t, detail), forbidden)
	}
	require.Equal(t, "created", p.only(recipient, "/snapshot-applications")["state"])
	p.assertHidden(other, sid)
	p.noDisclosure(snapshotEnd("O", "close", owner), 409, 404)
	p.noDisclosure(snapshotEnd(recipient, "withdraw", mine), 409, 404)
	p.noDisclosure(snapshotEnd(recipient, "revoke", record), 404)
	p.actNext(snapshotEnd(recipient, "dismiss", record), 200)
	p.assertHidden(recipient, sid)
}

func TestNextSnapshotHTTPLimitsAndWrongCoordinates(t *testing.T) {
	p := newShareProbe(t)
	source := p.eligible()
	invite := p.application("outside")
	for field, bad := range map[string][]any{
		"source_version": {nil, 0, 7},
		"selection":      {nil, reviewJSON{"field": "other", "start": 0, "end": 1}, reviewJSON{"field": "message", "start": 3, "end": 4}, reviewJSON{"field": "message", "start": 0, "end": 10}, reviewJSON{"field": "message", "start": 0, "end": 7, "text": "forged"}},
		"mask":           {nil, []any{reviewJSON{"start": 0, "end": 9}}, []any{reviewJSON{"start": 4, "end": 6}}, []any{reviewJSON{"start": 2, "end": 3}, reviewJSON{"start": 0, "end": 1}}},
		"expires_at":     {"later", shareTime(-time.Second), shareTime(8 * 24 * time.Hour)},
	} {
		for _, value := range bad {
			cmd := snapshotPreview(source, invite)
			cmd.input[field] = value
			p.noDisclosure(cmd, 400, 404, 409, 422)
		}
	}
	for _, q := range []string{"?bad=1", "?limit=101", "?limit=0", "?limit=1&limit=1", "?cursor=bad"} {
		require.Contains(t, []int{400, 404, 409, 422}, p.wire(0, "O", "/snapshot-invitations"+q, "", "", nil).status)
	}
	p.count(0, "SELECT count(*) FROM work_share_previews WHERE author_id=$1", p.user["O"])
	p.count(0, "SELECT count(*) FROM work_share_snapshots WHERE author_id=$1", p.user["O"])
	p.actNext(snapshotEnd("O", "close", invite), 200)
	require.Equal(t, "closed", p.only("outside", "/snapshot-applications")["state"])
	p.noDisclosure(snapshotPreview(source, invite), 404, 409)
	p.noDisclosure(reviewWrite{"O", "snapshot.issue", "/snapshot-invitations", "", reviewJSON{}, reviewJSON{"expires_at": shareTime(25 * time.Hour)}}, 422)
}

func TestNextSnapshotHTTPSourceChangesAndIndependentCopies(t *testing.T) {
	p := newShareProbe(t)
	source := p.eligible()
	first := p.disclosed(source, "outside")
	second := p.disclosed(source, "R1")
	p.actNext(snapshotEnd("O", "revoke", p.find("O", "/snapshots?direction=sent", "snapshot_id", first)), 200)
	p.assertHidden("outside", first)
	require.Equal(t, shareVisible, p.read("R1", "/snapshots/"+second, 200)["text"])
	pending := p.application("L")
	preview := p.actNext(snapshotPreview(source, pending), 201)
	create := snapshotCreate(preview)
	ticket := p.signed(create)
	_, err := p.pool.Exec(t.Context(), "UPDATE runs SET input=jsonb_build_object('message','revised input') WHERE id=(SELECT run_id FROM work_session_turns WHERE id=$1)", source["source_ref"])
	require.ErrorContains(t, err, "run creation identity is immutable")
	p.exec("UPDATE work_source_rights SET changed_at=clock_timestamp() WHERE source_ref=$1", source["source_ref"])
	p.commit(create, ticket, 409)
	require.Empty(t, p.rows("L", "/snapshots?direction=received"))
	require.Equal(t, shareVisible, p.read("R1", "/snapshots/"+second, 200)["text"])
	require.Empty(t, p.rows("O", "/snapshot-sources"))
	p.exec("UPDATE work_source_rights SET revoked_at=clock_timestamp() WHERE source_ref=$1", source["source_ref"])
	p.assertHidden("R1", second)
	p.sweep()
	p.count(0, "SELECT count(*) FROM work_share_snapshots WHERE id=$1 AND body IS NOT NULL", second)
	p.count(0, "SELECT count(*) FROM work_share_previews WHERE author_id=$1", p.user["O"])
}

func TestNextSnapshotHTTPPolicyEpochAndNarrowing(t *testing.T) {
	p := newShareProbe(t)
	source := p.eligible()
	old := p.disclosed(source, "outside")
	p.exec("UPDATE work_accounts SET eligible=false WHERE user_id=$1", p.user["outside"])
	p.exec("UPDATE work_accounts SET eligible=true,invalidated_at=NULL WHERE user_id=$1", p.user["outside"])
	p.assertHidden("outside", old)
	second := p.disclosed(source, "R1")
	decl := p.only("O", "/snapshot-declarations")
	p.toggleSource(false)
	p.assertHidden("R1", second)
	p.toggleSource(true)
	p.assertHidden("R1", second)
	p.actNext(snapshotWithdrawDeclaration(decl), 200)
	p.sweep()
	p.count(0, "SELECT count(*) FROM work_share_snapshots WHERE author_id=$1 AND body IS NOT NULL", p.user["O"])
	p.count(0, "SELECT count(*) FROM work_share_previews WHERE author_id=$1", p.user["O"])
}

func TestNextSnapshotHTTPConcurrentWithdrawalAndClock(t *testing.T) {
	shareRaceBatches(t, 8, snapshotWithdrawalRace)
}

func snapshotWithdrawalRace(t *testing.T, loops int) {
	p := newShareProbe(t)
	source := p.eligible()
	won := 0
	for n := 0; n < loops; n++ {
		invite := p.application("outside")
		preview := p.actNext(snapshotPreview(source, invite), 201)
		application := p.find("outside", "/snapshot-applications", "application_ref", invite["application_ref"].(string))
		result := p.raceNext(snapshotCreate(preview), snapshotEnd("outside", "withdraw", application))
		if result[0].status == 201 {
			won++
			id := result[0].body["result"].(reviewJSON)["snapshot_id"].(string)
			row := p.find("outside", "/snapshots?direction=received", "snapshot_id", id)
			p.actNext(snapshotEnd("outside", "dismiss", row), 200)
		}
		p.count(won, "SELECT count(*) FROM work_share_snapshots WHERE author_id=$1", p.user["O"])
	}
	t.Logf("withdrawal versus creation: %d rounds, %d created, %d withdrawn", loops, won, loops-won)
}

func TestNextSnapshotHTTPExpiryAfterWaitingOnPreview(t *testing.T) {
	p := newShareProbe(t)
	source := p.eligible()
	invite := p.application("L")
	preview := p.actNext(snapshotPreview(source, invite), 201)
	cmd := snapshotCreate(preview)
	ticket := p.signed(cmd)
	tx, err := p.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	var pid int32
	require.NoError(t, tx.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM work_share_previews WHERE id=$1 FOR UPDATE", preview["preview_ref"]).Scan(&pid))
	done := make(chan reviewResponse, 1)
	go func() { done <- p.commitAt(1, cmd, ticket) }()
	p.waiter(pid)
	_, err = tx.Exec(t.Context(), "UPDATE work_share_previews SET expires_at=clock_timestamp() WHERE id=$1", preview["preview_ref"])
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	require.Contains(t, []int{404, 409}, (<-done).status)
	require.Empty(t, p.rows("L", "/snapshots?direction=received"))
	p.sweep()
	p.count(0, "SELECT count(*) FROM work_share_previews WHERE id=$1", preview["preview_ref"])
}

func TestNextSnapshotHTTPActualMigrationConstraints(t *testing.T) {
	p := newShareProbe(t)
	for _, table := range []string{"work_source_policy", "work_source_rights", "work_source_declarations", "work_share_invitations", "work_share_applications", "work_share_previews", "work_share_snapshots", "work_share_recipients"} {
		require.True(t, p.installed(table), table)
	}
	source := p.eligible()
	sid := p.disclosed(source, "outside")
	for _, q := range []string{
		"UPDATE work_share_recipients SET recipient_epoch=0 WHERE snapshot_id=$1",
		"UPDATE work_share_snapshots SET author_epoch=0 WHERE id=$1",
		"UPDATE work_share_snapshots SET body='unmasked replacement' WHERE id=$1",
		"UPDATE work_share_recipients SET recipient_id=gen_random_uuid() WHERE snapshot_id=$1",
		"UPDATE work_share_snapshots SET expires_at=expires_at+interval '1 microsecond' WHERE id=$1",
	} {
		tag, err := p.pool.Exec(t.Context(), q, sid)
		require.True(t, err != nil || tag.RowsAffected() == 0)
		if err != nil {
			require.True(t, strings.Contains(err.Error(), "235") || strings.Contains(err.Error(), "55000"))
		}
	}
	require.NoError(t, pgx.BeginFunc(t.Context(), p.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(t.Context(), "SELECT 1 FROM work_share_snapshots WHERE id=$1 FOR SHARE", sid)
		return err
	}))
	p.count(1, "SELECT count(*) FROM work_share_snapshots WHERE id=$1 AND body=$2", sid, shareVisible)
	require.NotEmpty(t, uuid.MustParse(sid))
}
