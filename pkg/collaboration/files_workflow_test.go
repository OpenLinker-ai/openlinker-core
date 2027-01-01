package collaboration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

type filesFixture struct {
	t                                   *testing.T
	pool                                *pgxpool.Pool
	itemID, lead, user, reviewer, owner string
}

func filesNewFixture(t *testing.T) *filesFixture {
	t.Helper()
	pool := filesPool(t)
	tx := filesTx(t, pool)
	filesExec(t, tx, `UPDATE work_mode SET mode='on',ready=true,verified=true,extensions=jsonb_set(extensions,'{files}','"on"') WHERE singleton`)
	itemID, lead, user, reviewer, owner := filesSeedItem(t, tx)
	require.NoError(t, tx.Commit(t.Context()))
	return &filesFixture{t, pool, itemID, lead, user, reviewer, owner}
}

func (f *filesFixture) command(actor string) *command {
	f.t.Helper()
	tx := filesTx(f.t, f.pool)
	h := echo.New().NewContext(httptest.NewRequest(http.MethodGet, "/files", nil), httptest.NewRecorder())
	c := &command{ctx: f.t.Context(), pool: f.pool, tx: tx, actor: actor, epoch: 1, cfg: &config.Config{JWTSecret: id(), WorkExtensions: "files:on"}, http: h,
		mode: "on", query: url.Values{}, target: M{"item_id": f.itemID}, input: M{}}
	require.NoError(f.t, c.loadMode(" FOR SHARE", false))
	return c
}

func (f *filesFixture) run(actor string, fn func(*command) (M, error), prepare func(*command), ok bool) M {
	f.t.Helper()
	c := f.command(actor)
	defer c.tx.Rollback(context.Background())
	prepare(c)
	result, err := fn(c)
	if !ok {
		require.Error(f.t, err)
		require.Nil(f.t, result)
		return nil
	}
	require.NoError(f.t, err)
	require.NoError(f.t, c.tx.Commit(c.ctx))
	return result
}

func (f *filesFixture) reserve(payload []byte, mime, hash string) string {
	f.t.Helper()
	result := f.run(f.user, fileReserve, func(c *command) {
		c.kind = "file.reserve"
		c.condition = "J1"
		c.input = M{"target_version": json.Number("1"), "lead_term": f.lead, "criterion_id": "K1", "name": "test", "media_type": mime,
			"size": json.Number(strconv.Itoa(len(payload))), "sha256": hash, "expires_at": c.now.Add(9 * 24 * time.Hour).Format(time.RFC3339Nano)}
	}, true)
	require.True(f.t, exact(result, "item_id", "file_id", "upload_generation", "version", "chunk_count", "upload_until", "expires_at", "status"))
	require.Equal(f.t, "reserved", str(result, "status"))
	require.Equal(f.t, int64(1), num(result, "upload_generation"))
	return str(result, "file_id")
}

func (f *filesFixture) put(fid string, index int, data []byte, success bool) {
	f.t.Helper()
	result := f.run(f.user, filePutChunk, func(c *command) {
		c.kind = "file.chunk"
		c.condition = "C1"
		c.target["file_id"] = fid
		c.target["index"] = strconv.Itoa(index)
		c.http = filesTestHTTP(strconv.Itoa(index), data)
		var err error
		c.input, err = fileChunkInput(c.http, c.condition)
		require.NoError(f.t, err)
	}, success)
	if success {
		require.Equal(f.t, "stored", str(result, "status"))
		require.Equal(f.t, strconv.Itoa(index), str(result, "index"))
	}
}

func (f *filesFixture) getFile(fid string) M {
	f.t.Helper()
	return f.run(f.user, fileGet, func(c *command) { c.target["file_id"] = fid }, true)
}

func (f *filesFixture) finish(fid string, cancel bool, ok bool) M {
	f.t.Helper()
	info := f.getFile(fid)
	fn := fileComplete
	if cancel {
		fn = fileCancel
	}
	return f.run(f.user, fn, func(c *command) {
		c.kind = "file.complete"
		if cancel {
			c.kind = "file.cancel"
		}
		c.target["file_id"] = fid
		c.input = M{"upload_generation": json.Number("1")}
		c.condition = fmt.Sprintf("U%d", num(info, "version"))
	}, ok)
}

func (f *filesFixture) count(q string, args ...any) int {
	f.t.Helper()
	var n int
	require.NoError(f.t, f.pool.QueryRow(f.t.Context(), q, args...).Scan(&n))
	return n
}

func (f *filesFixture) submit(fid string) string {
	f.t.Helper()
	record := f.getFile(fid)
	require.Equal(f.t, "ready", str(record, "status"))
	c := f.command(f.user)
	defer c.tx.Rollback(context.Background())
	i, err := c.item(f.itemID)
	require.NoError(f.t, err)
	draft := M{"extensions": M{"files": []any{M{"file_id": fid, "version": record["version"], "criterion_id": "K1"}}}}
	_, err = fileDelivery(c, i, M{"extensions": M{}}, "")
	require.Error(f.t, err)
	preview, err := fileDelivery(c, i, draft, "")
	require.NoError(f.t, err)
	require.Len(f.t, list(preview, "files"), 1)
	delivery := id()
	filesExec(f.t, c.tx, `INSERT INTO work_deliveries(id,item_id,lead_term,version,summary,findings,manifest_ref,brief_ref,receipt_ref,files,contributions)
	SELECT $1,id,$2,next_version,'evidence','[]','manifest',brief_ref,$3,$4,'[]' FROM work_items WHERE id=$5`, delivery, f.lead, id(), preview["files"], i.ID)
	filesExec(f.t, c.tx, `INSERT INTO work_recipients(item_id,delivery_id,slot,term_id,person_ref)
	SELECT item_id,$2,slot,id,person_ref FROM work_terms WHERE item_id=$1`, i.ID, delivery)
	filesExec(f.t, c.tx, `INSERT INTO work_reviews(item_id,delivery_id,lead_term,reviewer_term,review_mode,status)
	SELECT item_id,$2,$3,id,'single','pending' FROM work_terms WHERE item_id=$1 AND slot='R1'`, i.ID, delivery, f.lead)
	filesExec(f.t, c.tx, `UPDATE work_items SET state='review',next_version=2,revision=revision+1 WHERE id=$1`, i.ID)
	i.State = "review"
	i.NextVersion = 2
	_, err = fileDelivery(c, i, draft, delivery)
	require.NoError(f.t, err)
	require.NoError(f.t, fileChange(c, i, "delivery.submit"))
	require.NoError(f.t, c.tx.Commit(c.ctx))
	require.Equal(f.t, 1, f.count("SELECT count(*) FROM work_delivery_files WHERE file_id=$1", fid))
	return delivery
}

func (f *filesFixture) download(user, delivery, fid string, index int, ok bool) []byte {
	f.t.Helper()
	c := f.command(user)
	defer c.tx.Rollback(context.Background())
	c.target["file_id"], c.target["delivery_id"], c.target["index"] = fid, delivery, strconv.Itoa(index)
	w := httptest.NewRecorder()
	c.http = echo.New().NewContext(httptest.NewRequest("GET", "/chunks", nil), w)
	err := fileDownload(c)
	if !ok {
		require.Error(f.t, err)
		require.Empty(f.t, w.Body.Bytes())
		return nil
	}
	require.NoError(f.t, err)
	require.NoError(f.t, c.tx.Commit(c.ctx))
	require.Equal(f.t, http.StatusOK, w.Code)
	require.Equal(f.t, "application/octet-stream", w.Header().Get("Content-Type"))
	require.Contains(f.t, w.Header().Get("Cache-Control"), "no-store")
	require.Equal(f.t, "nosniff", w.Header().Get("X-Content-Type-Options"))
	return w.Body.Bytes()
}

func TestFilesUploadScanBindDownloadAndRevoke(t *testing.T) {
	f := filesNewFixture(t)
	payload := append(bytes.Repeat([]byte{'x'}, (1<<20)-1), []byte("验收")...)
	fid := f.reserve(payload, "text/plain", filesTestHash(payload))
	f.run(f.owner, fileGet, func(c *command) { c.target["file_id"] = fid }, false)
	f.run(f.reviewer, fileGet, func(c *command) { c.target["file_id"] = fid }, false)
	f.put(fid, 1, payload[1<<20:], false)
	f.put(fid, 0, payload[:1<<20], true)
	f.put(fid, 0, payload[:1<<20], true)
	f.put(fid, 0, bytes.Repeat([]byte{'z'}, 1<<20), false)
	f.finish(fid, false, false)
	require.Len(t, f.getFile(fid)["received"], 1)
	f.put(fid, 1, payload[1<<20:], true)
	require.Equal(t, "uploaded", str(f.getFile(fid), "status"))
	require.Equal(t, "scanning", str(f.finish(fid, false, true), "status"))
	f.download(f.user, id(), fid, 0, false)
	require.NoError(t, RunFileScans(t.Context(), f.pool))
	del := f.submit(fid)
	f.finish(fid, true, false)
	f.download(f.reviewer, id(), fid, 0, false)
	f.download(f.reviewer, del, id(), 0, false)
	require.Equal(t, payload[:1<<20], f.download(f.reviewer, del, fid, 0, true))
	require.Equal(t, payload[1<<20:], f.download(f.owner, del, fid, 1, true))
	c := f.command(f.reviewer)
	i, err := c.item(f.itemID)
	require.NoError(t, err)
	require.NoError(t, fileDecision(c, i, del))
	require.NoError(t, c.tx.Rollback(c.ctx))
	_, err = f.pool.Exec(t.Context(), "UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", f.reviewer)
	require.NoError(t, err)
	f.download(f.reviewer, del, fid, 1, false)
	require.Equal(t, payload[1<<20:], f.download(f.owner, del, fid, 1, true))
}

func TestFilesQuarantineAndStaleScans(t *testing.T) {
	f := filesNewFixture(t)
	for _, tc := range []struct {
		label, mime           string
		body                  []byte
		replaceDigest, cancel bool
	}{
		{"digest", "text/plain", []byte("report"), true, false},
		{"type", "image/png", []byte("text"), false, false},
		{"bad-utf8", "text/plain", []byte{0xff, 0x01}, false, false},
		{"scan", "image/png", append(filesTestPNG(t), 'x'), false, false},
		{"canceled", "text/plain", []byte("report"), false, true},
	} {
		t.Run(tc.label, func(t *testing.T) {
			sum := filesTestHash(tc.body)
			if tc.replaceDigest {
				sum = filesTestHash([]byte("different"))
			}
			fid := f.reserve(tc.body, tc.mime, sum)
			f.put(fid, 0, tc.body, true)
			f.finish(fid, false, true)
			want := "rejected"
			if tc.cancel {
				f.finish(fid, true, true)
				want = "canceled"
			}
			require.NoError(t, RunFileScans(t.Context(), f.pool))
			require.NoError(t, RunFileScans(t.Context(), f.pool))
			require.Equal(t, want, str(f.getFile(fid), "status"))
			require.Zero(t, f.count(`SELECT count(*) FROM work_file_chunks c JOIN work_files f ON f.object_id=c.object_id WHERE f.id=$1`, fid))
			f.put(fid, 0, tc.body, false)
		})
	}
}

func TestFilesAvailabilityAndCleanup(t *testing.T) {
	f := filesNewFixture(t)
	p := filesTestPNG(t)
	fid := f.reserve(p, "image/png", filesTestHash(p))
	f.put(fid, 0, p, true)
	f.finish(fid, false, true)
	require.NoError(t, RunFileScans(t.Context(), f.pool))
	del := f.submit(fid)
	require.Equal(t, p, f.download(f.reviewer, del, fid, 0, true))
	for _, tc := range []struct {
		state string
		ok    bool
	}{{"unknown", false}, {"available", true}, {"missing", false}} {
		_, err := f.pool.Exec(t.Context(), `UPDATE work_files SET availability=$2,
			unavailable_at=CASE WHEN $2='available' THEN NULL ELSE clock_timestamp() END
			WHERE id=$1`, fid, tc.state)
		require.NoError(t, err)
		c := f.command(f.reviewer)
		i, err := c.item(f.itemID)
		require.NoError(t, err)
		err = fileDecision(c, i, del)
		if tc.ok {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}
		require.NoError(t, c.tx.Commit(c.ctx))
		f.download(f.reviewer, del, fid, 0, tc.ok)
	}
	require.Equal(t, 1, f.count(`SELECT count(*) FROM work_reviews WHERE delivery_id=$1 AND status='void' AND void_reason='file_unavailable'`, del))
	require.Zero(t, f.count(`SELECT count(*) FROM work_decisions WHERE item_id=$1`, f.itemID))
	c := f.command(f.user)
	i, err := c.item(f.itemID)
	require.NoError(t, err)
	filesExec(t, c.tx, `UPDATE work_items SET body_until=clock_timestamp(),cleared_at=clock_timestamp() WHERE id=$1`, i.ID)
	require.NoError(t, fileChange(c, i, "body_removed"))
	require.NoError(t, c.tx.Commit(c.ctx))
	require.Zero(t, f.count("SELECT count(*) FROM work_files WHERE id=$1", fid))
	require.Zero(t, f.count("SELECT count(*) FROM work_delivery_files WHERE delivery_id=$1", del))
	f.download(f.owner, del, fid, 0, false)
}

func TestFilesConcurrentReservationSlots(t *testing.T) {
	f := filesNewFixture(t)
	for j := 0; j < 4; j++ {
		f.reserve([]byte("x"), "text/plain", filesTestHash([]byte("x")))
	}
	for n := 0; n < 100; n++ {
		clients := []*command{f.command(f.user), f.command(f.user)}
		start := make(chan struct{})
		type result struct {
			id  string
			err error
		}
		results := make(chan result, 2)
		for _, c := range clients {
			go func(c *command) {
				<-start
				c.kind, c.condition = "file.reserve", "J1"
				c.input = M{"lead_term": f.lead, "target_version": json.Number("1"), "criterion_id": "K1", "name": "test", "media_type": "text/plain", "size": json.Number("1"), "sha256": filesTestHash([]byte("x")), "expires_at": c.now.Add(8 * 24 * time.Hour).Format(time.RFC3339Nano)}
				r, err := fileReserve(c)
				if err == nil {
					err = c.tx.Commit(c.ctx)
				} else {
					_ = c.tx.Rollback(context.Background())
				}
				results <- result{str(r, "file_id"), err}
			}(c)
		}
		close(start)
		a, b := <-results, <-results
		require.NotEqual(t, a.err == nil, b.err == nil, "must reserve precisely one remaining slot")
		if a.err != nil {
			a = b
		}
		require.Equal(t, 5, f.count(`SELECT count(*) FROM work_files WHERE item_id=$1 AND status='reserved'`, f.itemID))
		f.finish(a.id, true, true)
	}
	t.Log("100 concurrent pairs, one reservation per pair")
}
