package collaboration_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextSnapshotHTTPDeskLookupClosesWithApplication(t *testing.T) {
	p := newShareProbe(t)
	source := p.eligible()
	row := p.application("outside")
	path := "/desk?lane=mine&source=snapshots"
	author := p.read("O", path, 200)
	require.Len(t, author["groups"], 1)
	action := author["groups"].([]any)[0].(reviewJSON)["actions"].([]any)[0].(reviewJSON)
	require.Equal(t, "sharing", action["route_kind"])
	require.Equal(t, row["invitation_id"], action["target"].(reviewJSON)["invitation_id"])
	route := "/desk/actions/" + action["action_ref"].(string)
	detail := p.read("O", route, 200)
	require.Contains(t, detail["allowed_actions"], "snapshot.close")
	require.Contains(t, detail["allowed_actions"], "snapshot.preview")
	for _, who := range []string{"L", "outside"} {
		require.Empty(t, p.read(who, path, 200)["groups"])
		p.read(who, route, 404)
	}
	cmd := snapshotCreate(p.actNext(snapshotPreview(source, row), 201))
	ticket := p.signed(cmd)
	p.actNext(snapshotEnd("outside", "withdraw", p.only("outside", "/snapshot-applications")), 200)
	p.read("O", route, 404)
	require.Empty(t, p.read("O", path, 200)["groups"])
	require.Contains(t, []int{404, 409}, p.commitAt(0, cmd, ticket).status)
	p.count(0, "SELECT count(*) FROM work_share_snapshots WHERE author_id=$1", p.user["O"])
	p.count(0, "SELECT count(*) FROM work_share_previews WHERE author_id=$1", p.user["O"])
}

func TestNextSnapshotHTTPDisabledWithResidualCloseout(t *testing.T) {
	p := newShareProbe(t)
	p.application("outside")
	initial := p.read("outside", "/closeout", 200)
	require.False(t, initial["cleared"].(bool))
	p.exec("UPDATE work_next_policies SET mode='disabled' WHERE feature='snapshots'")
	p.count(1, "SELECT count(*) FROM work_share_invitations WHERE author_id=$1 AND state='pending'", p.user["O"])
	for _, who := range []string{"outside", "O"} {
		page := p.read(who, "/closeout", 200)
		require.False(t, page["cleared"].(bool))
		require.Contains(t, page["coverage"], reviewJSON{"source": "snapshots", "state": "unknown"})
		for _, item := range page["items"].([]any) {
			row := item.(reviewJSON)
			if row["source"] == "snapshots" {
				require.Empty(t, row["allowed_actions"])
			}
		}
	}
	other := p.read("R1", "/closeout", 200)
	require.Contains(t, other["coverage"], reviewJSON{"source": "snapshots", "state": "not_applicable"})
}

func TestNextSnapshotHTTPExpiryReceiptsAndReplay(t *testing.T) {
	p := newShareProbe(t)
	source := p.eligible()
	row := p.application("outside")
	preview := snapshotPreview(source, row)
	preview.input["expires_at"] = shareTime(2 * time.Second)
	shown := p.actNext(preview, 201)
	cmd := snapshotCreate(shown)
	ticket := p.signed(cmd)
	created := p.commit(cmd, ticket, 201)
	sid := created["snapshot_id"].(string)
	require.Equal(t, created, p.commit(cmd, ticket, 200))
	detail := p.read("outside", "/snapshots/"+sid, 200)
	require.Equal(t, shown["display"].(reviewJSON)["expires_at"], detail["expires_at"])
	_, err := p.pool.Exec(t.Context(), "SELECT pg_sleep(greatest(0,extract(epoch FROM (expires_at-clock_timestamp())))) FROM work_share_snapshots WHERE id=$1", sid)
	require.NoError(t, err)
	p.assertHidden("outside", sid)
	require.NotContains(t, reviewsWire(t, p.wire(1, "O", "/operations/"+ticket["op_ref"].(string), "", "", nil).body), shareVisible)
	p.sweep()
	p.sweep()
	p.count(1, `SELECT count(*) FROM work_share_snapshots s JOIN work_deletion_jobs j ON j.id=s.medium_ref
        WHERE s.id=$1 AND s.body IS NULL AND s.body_bytes=0 AND s.end_reason='expired'
        AND j.completed_at IS NOT NULL AND j.locator IS NULL AND j.receipt='deleted'`, sid)
}

func TestNextSnapshotHTTPAccountsAndPolicyAreRecheckedAfterLocks(t *testing.T) {
	for _, variant := range []string{"author", "applicant", "display", "declaration", "close", "previews", "policy"} {
		t.Run(variant, func(t *testing.T) {
			p := newShareProbe(t)
			source := p.eligible()
			row := p.application("outside")
			shown := p.actNext(snapshotPreview(source, row), 201)
			cmd := snapshotCreate(shown)
			ticket := p.signed(cmd)
			switch variant {
			case "author", "applicant":
				who := "O"
				if variant == "applicant" {
					who = "outside"
				}
				p.exec("UPDATE work_accounts SET eligible=false WHERE user_id=$1", p.user[who])
				p.exec("UPDATE work_accounts SET eligible=true,invalidated_at=NULL WHERE user_id=$1", p.user[who])
			case "display":
				p.exec("UPDATE users SET display_name='different display' WHERE id=$1", p.user["outside"])
			case "declaration":
				p.actNext(snapshotWithdrawDeclaration(p.only("O", "/snapshot-declarations")), 200)
				p.actNext(snapshotDeclaration(p.only("O", "/snapshot-candidates")), 201)
			case "close":
				p.actNext(snapshotEnd("O", "close", row), 200)
			case "previews":
				p.exec("UPDATE work_next_policies SET mode='finishing' WHERE feature='snapshots'")
				p.exec("UPDATE work_next_policies SET mode='on' WHERE feature='snapshots'")
			case "policy":
				p.toggleSource(false)
				p.toggleSource(true)
			}
			status := p.commitAt(0, cmd, ticket).status
			require.Contains(t, []int{401, 403, 404, 409, 410}, status)
			p.count(0, "SELECT count(*) FROM work_share_snapshots WHERE author_id=$1", p.user["O"])
		})
	}
}

func TestNextSnapshotHTTPFinishingAndOldCursor(t *testing.T) {
	p := newShareProbe(t)
	source := p.eligible()
	first := p.disclosed(source, "outside")
	second := p.disclosed(source, "outside")
	route := "/snapshots?direction=received&limit=1"
	result := p.read("outside", route, 200)
	require.Equal(t, second, result["items"].([]any)[0].(reviewJSON)["snapshot_id"])
	cursor := result["next_cursor"].(string)
	p.read("R1", route+"&cursor="+cursor, 404)
	p.read("outside", "/snapshots?direction=sent&limit=1&cursor="+cursor, 404)
	record := p.find("O", "/snapshots?direction=sent", "snapshot_id", first)
	p.actNext(snapshotEnd("O", "revoke", record), 200)
	require.Empty(t, p.rows("outside", route+"&cursor="+cursor))
	p.exec("UPDATE work_next_policies SET mode='finishing' WHERE feature='snapshots'")
	p.noDisclosure(snapshotIssue(), 403, 409)
	p.actNext(snapshotEnd("outside", "dismiss", p.only("outside", "/snapshots?direction=received")), 200)
	p.actNext(snapshotWithdrawDeclaration(p.only("O", "/snapshot-declarations")), 200)
	p.exec("UPDATE work_next_policies SET mode='on' WHERE feature='snapshots'")
	p.assertHidden("outside", second)
}

func TestNextSnapshotHTTPIndependentDisclosureAndSourceRollback(t *testing.T) {
	p := newShareProbe(t)
	source := p.eligible()
	p.count(0, "SELECT count(*) FROM work_share_snapshots WHERE author_id=$1", p.user["O"])
	invitation := p.application("outside")
	cmd := snapshotCreate(p.actNext(snapshotPreview(source, invitation), 201))
	ticket := p.signed(cmd)
	tx, err := p.pool.Begin(t.Context())
	require.NoError(t, err)
	defer tx.Rollback(context.Background())
	var pid int32
	require.NoError(t, tx.QueryRow(t.Context(), "SELECT pg_backend_pid() FROM work_source_rights WHERE source_ref=$1 FOR UPDATE", source["source_ref"]).Scan(&pid))
	result := make(chan reviewResponse, 1)
	go func() { result <- p.commitAt(1, cmd, ticket) }()
	p.waiter(pid)
	_, err = tx.Exec(t.Context(), "UPDATE work_source_rights SET revoked_at=clock_timestamp() WHERE source_ref=$1", source["source_ref"])
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	require.Contains(t, []int{404, 409}, (<-result).status)
	p.count(0, "SELECT count(*) FROM work_share_snapshots WHERE author_id=$1", p.user["O"])
	p.actNext(snapshotEnd("O", "close", invitation), 200)
	p.actNext(snapshotWithdrawDeclaration(p.only("O", "/snapshot-declarations")), 200)
	p.sweep()
	p.count(0, "SELECT count(*) FROM work_share_previews WHERE author_id=$1", p.user["O"])
	p.noDisclosure(reviewWrite{"O", "snapshot.create", "/snapshots", "", reviewJSON{}, reviewJSON{"preview_ref": uuid.NewString()}}, 404, 409)
}
