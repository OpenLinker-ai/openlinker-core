package collaboration

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextInventoryMaterialRelease(t *testing.T) {
	f := nextSessionDB(t)
	member, user := nextSessionJoin(f)
	f.exec("UPDATE work_session_scopes SET state='sealed' WHERE session_id=$1", f.session)
	upload := id()
	data := []byte("abc")
	f.exec(`INSERT INTO work_proposal_uploads(upload_id,session_id,member_id,user_id,epoch,generation,media_type,size_bytes,digest,created_at,expires_at)
 SELECT $1,$2,$3,$4,1,generation,'text/plain',$5,$6,now(),now()+interval '30 minutes' FROM work_session_scopes WHERE session_id=$2`, upload, f.session, member, user, len(data), fileDigest(data))
	f.exec(`INSERT INTO work_proposal_chunks(upload_id,chunk_index,content,digest,created_at) VALUES($1,0,$2,$3,clock_timestamp())`, upload, data, fileDigest(data))
	report := func() M {
		tx, err := f.pool.Begin(f.ctx)
		require.NoError(t, err)
		defer tx.Rollback(context.Background())
		source, ok := nextInventorySources[130]
		require.True(t, ok)
		b := nextInventoryBalance{blocks: map[string]int64{}}
		out, err := b.summarize(f.ctx, tx, source, time.Now())
		require.NoError(t, err)
		require.Zero(t, out["missing_evidence"])
		require.Zero(t, out["byte_difference"])
		return out
	}
	before := report()
	require.GreaterOrEqual(t, num(before, "unresolved"), int64(2))
	f.exec("UPDATE work_proposal_uploads SET state='closed',closed_at=clock_timestamp(),revision=revision+1 WHERE upload_id=$1", upload)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_proposal_uploads WHERE upload_id=$1 AND source_removed_bytes=3 AND source_removed_chunks=1", upload))
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_material_uses WHERE upload_id=$1 AND removed_bytes=0 AND released_at IS NOT NULL", upload))
	after := report()
	require.Equal(t, num(before, "unresolved")-2, num(after, "unresolved"))
	require.Equal(t, num(before, "cleared")+2, num(after, "cleared"))
}
