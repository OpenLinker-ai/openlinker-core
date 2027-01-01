package collaboration_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNextSnapshotHTTPSharedCapacityAndPreviewLimit(t *testing.T) {
	p := newShareProbe(t)
	source := p.eligible()
	app := p.application("outside")
	preview := snapshotPreview(source, app)
	for i := 0; i < 5; i++ {
		p.actNext(preview, 201)
	}
	p.noDisclosure(preview, 409, 429)
	p.count(5, "SELECT count(*) FROM work_share_previews WHERE author_id=$1", p.user["O"])
	p.actNext(snapshotEnd("O", "close", app), 200)
	p.count(0, "SELECT count(*) FROM work_share_previews WHERE author_id=$1", p.user["O"])
	one := snapshotCreate(p.actNext(snapshotPreview(source, p.application("L")), 201))
	two := snapshotCreate(p.actNext(snapshotPreview(source, p.application("R1")), 201))
	padding := uuid.NewString()
	p.exec(`INSERT INTO work_usage(item_id,user_id,op_ref,bytes,reserved)
		SELECT $1,$2,$3,(128::bigint<<20)-$4::bigint-coalesce(sum(bytes),0),false FROM work_usage WHERE NOT reserved AND user_id=$2`,
		p.item, p.user["O"], padding, len(shareVisible))
	p.raceNext(one, two)
	p.count(1, "SELECT count(*) FROM work_share_snapshots WHERE author_id=$1 AND body IS NOT NULL", p.user["O"])
	p.count(1, `SELECT count(*) FROM work_usage u JOIN work_share_snapshots s ON s.operation_id=u.op_ref
		WHERE s.author_id=$1 AND u.user_id=s.author_id AND u.bytes=octet_length(s.body) AND NOT u.reserved`, p.user["O"])
	record := p.only("O", "/snapshots?direction=sent")
	p.actNext(snapshotEnd("O", "revoke", record), 200)
	p.count(0, `SELECT count(*) FROM work_usage u JOIN work_share_snapshots s ON s.operation_id=u.op_ref WHERE s.author_id=$1`, p.user["O"])
	p.exec("DELETE FROM work_usage WHERE op_ref=$1", padding)
}

func TestNextSnapshotHTTPMemberGenerationDoesNotRevive(t *testing.T) {
	p := newShareProbe(t)
	source := p.eligible()
	sid := p.disclosed(source, "outside")
	p.exec(`INSERT INTO work_next_members(user_id,enabled) VALUES($1,false)
		ON CONFLICT(user_id) DO UPDATE SET enabled=false`, p.user["outside"])
	p.exec("UPDATE work_next_members SET enabled=true WHERE user_id=$1", p.user["outside"])
	p.assertHidden("outside", sid)
	p.sweep()
	p.count(1, "SELECT count(*) FROM work_share_snapshots WHERE id=$1 AND body IS NULL AND end_reason='lost'", sid)
	next := p.disclosed(source, "outside")
	require.Equal(t, shareVisible, p.read("outside", "/snapshots/"+next, 200)["text"])
	p.exec(`INSERT INTO work_next_members(user_id,enabled) VALUES($1,false)
		ON CONFLICT(user_id) DO UPDATE SET enabled=false`, p.user["O"])
	p.exec("UPDATE work_next_members SET enabled=true WHERE user_id=$1", p.user["O"])
	p.assertHidden("outside", next)
	require.Empty(t, p.rows("O", "/snapshot-sources"))
	p.actNext(snapshotWithdrawDeclaration(p.only("O", "/snapshot-declarations")), 200)
}

func TestNextSnapshotHTTPRestrictedInputs(t *testing.T) {
	p := newShareProbe(t)
	p.shareSession()
	p.toggleSource(true)
	for _, raw := range []string{"Authorization: Bearer synthetic-credential", "password=synthetic-example", "-----BEGIN " + "PRIVATE KEY-----\nfixture\n-----END " + "PRIVATE KEY-----"} {
		p.sendText(raw)
	}
	require.Empty(t, p.rows("O", "/snapshot-candidates"))
	p.count(0, "SELECT count(*) FROM work_source_rights WHERE author_id=$1", p.user["O"])
	issued := snapshotIssue()
	issued.input["expires_at"] = nil
	code := p.actNext(issued, 201)
	require.Len(t, code["invitation_code"], 43)
	for i := 0; i < 10; i++ {
		p.actNext(snapshotApply("outside", code), 200)
		if i < 9 {
			code = p.actNext(issued, 201)
		}
	}
	p.noDisclosure(snapshotApply("outside", p.actNext(issued, 201)), 429)
}
