package collaboration_test

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextSnapshotHTTPOrderedInvitationChanges(t *testing.T) {
	p := newShareProbe(t)
	source := p.eligible()
	for _, op := range []string{"withdraw", "close"} {
		for _, createWins := range []bool{false, true} {
			row := p.application("outside")
			create := snapshotCreate(p.actNext(snapshotPreview(source, row), 201))
			close := snapshotEnd("O", "close", row)
			if op == "withdraw" {
				close = snapshotEnd("outside", "withdraw", p.find("outside", "/snapshot-applications", "application_ref", row["application_ref"].(string)))
			}
			ct, wt := p.signed(create), p.signed(close)
			count := 0
			if createWins {
				record := p.commit(create, ct, 201)
				require.Contains(t, []int{404, 409}, p.commitAt(0, close, wt).status)
				require.Equal(t, shareVisible, p.read("outside", "/snapshots/"+record["snapshot_id"].(string), 200)["text"])
				count = 1
			} else {
				result := p.commit(close, wt, 200)
				require.Equal(t, result, p.commit(close, wt, 200))
				require.Contains(t, []int{404, 409}, p.commitAt(0, create, ct).status)
			}
			p.count(count, "SELECT count(*) FROM work_share_snapshots WHERE application_id=$1", row["application_ref"])
			p.count(0, "SELECT count(*) FROM work_share_previews WHERE application_id=$1", row["application_ref"])
		}
	}
}

func TestNextSnapshotHTTPConcurrentClaimAndConfirm(t *testing.T) {
	shareRaceBatches(t, 8, func(t *testing.T, n int) {
		p := newShareProbe(t)
		source := p.eligible()
		for j := 0; j < n; j++ {
			issued := p.actNext(snapshotIssue(), 201)
			responses := p.raceNext(snapshotApply("outside", issued), snapshotApply("R1", issued))
			winner, loser := "outside", "R1"
			if responses[1].status == 200 {
				winner, loser = loser, winner
			}
			row := p.find("O", "/snapshot-invitations", "invitation_id", issued["invitation_id"].(string))
			p.count(1, "SELECT count(*) FROM work_share_applications WHERE invitation_id=$1 AND recipient_id=$2", issued["invitation_id"], p.user[winner])
			preview := snapshotPreview(source, row)
			first := snapshotCreate(p.actNext(preview, 201))
			second := first
			if j%2 != 0 {
				second = snapshotCreate(p.actNext(preview, 201))
			}
			result := p.raceNext(first, second)
			created := result[0]
			if created.status != 201 {
				created = result[1]
			}
			id := created.body["result"].(reviewJSON)["snapshot_id"].(string)
			p.count(1, "SELECT count(*) FROM work_share_snapshots WHERE application_id=$1 AND id=$2", row["application_ref"], id)
			p.count(1, "SELECT count(*) FROM work_share_recipients WHERE snapshot_id=$1 AND recipient_id=$2", id, p.user[winner])
			p.count(0, "SELECT count(*) FROM work_share_previews WHERE application_id=$1", row["application_ref"])
			p.assertHidden(loser, id)
			require.Equal(t, shareVisible, p.read(winner, "/snapshots/"+id, 200)["text"])
		}
		t.Logf("two-instance invitation claims and single-use confirmations: %d rounds", n)
	})
}

func TestNextSnapshotHTTPGrantLossAndIndependentOwner(t *testing.T) {
	p := newShareProbe(t)
	independent := p.disclosed(p.eligible(), "R1")
	agent, grant, _ := p.sourceAgent()
	p.exec("UPDATE agents SET visibility='private' WHERE id=$1", agent)
	session := p.write(reviewWrite{"L", "session.create", "/sessions", "", reviewJSON{}, reviewJSON{"agent_id": agent, "title": "Authority with a grant"}}, 201)["session_id"].(string)
	turn := p.sendTurn(reviewWrite{"L", "session.send", "/sessions/" + session + "/messages", "", reviewJSON{"session_id": session}, reviewJSON{"text": shareOriginal, "reference": nil}})
	p.count(1, "SELECT count(*) FROM work_source_rights WHERE source_ref=$1 AND basis='grant' AND grant_id=$2 AND grant_version=3", turn, grant)
	declare := snapshotDeclaration(p.only("L", "/snapshot-candidates"))
	declare.who = "L"
	p.actNext(declare, 201)
	source := p.only("L", "/snapshot-sources")
	issue := snapshotIssue()
	issue.who = "L"
	prepare := func() reviewWrite {
		application := p.actNext(snapshotApply("outside", p.actNext(issue, 201)), 200)
		preview := snapshotPreview(source, application)
		preview.who = "L"
		cmd := snapshotCreate(p.actNext(preview, 201))
		cmd.who = "L"
		return cmd
	}
	sid := p.actNext(prepare(), 201)["snapshot_id"].(string)
	require.Equal(t, shareVisible, p.read("outside", "/snapshots/"+sid, 200)["text"])
	create := prepare()
	ticket := p.signed(create)
	p.exec(reviewRevoke, grant)
	require.Contains(t, []int{404, 409}, p.commitAt(1, create, ticket).status)
	p.assertHidden("outside", sid)
	require.Empty(t, p.rows("L", "/snapshot-sources"))
	require.Equal(t, shareVisible, p.read("R1", "/snapshots/"+independent, 200)["text"])
	p.sweep()
	p.count(1, "SELECT count(*) FROM work_share_snapshots WHERE id=$1 AND end_reason='lost' AND body IS NULL", sid)
	p.count(0, "SELECT count(*) FROM work_share_previews WHERE author_id=$1", p.user["L"])
	p.count(1, "SELECT count(*) FROM work_share_snapshots WHERE id=$1 AND body=$2", independent, shareVisible)
}
