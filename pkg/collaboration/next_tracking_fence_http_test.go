package collaboration_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func (p *checkProbe) linkFrom(path, token, origin, fetch string, body reviewJSON, want int) reviewJSON {
	p.t.Helper()
	raw, e := json.Marshal(body)
	require.NoError(p.t, e)
	req, e := http.NewRequestWithContext(p.t.Context(), http.MethodPost, p.api[1].URL+"/api/v1/connection-links"+path, bytes.NewReader(raw))
	require.NoError(p.t, e)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", origin)
	req.Header.Set("Sec-Fetch-Site", fetch)
	res, e := p.api[1].Client().Do(req)
	require.NoError(p.t, e)
	defer res.Body.Close()
	require.Equal(p.t, want, res.StatusCode)
	var out reviewJSON
	require.NoError(p.t, json.NewDecoder(res.Body).Decode(&out))
	return out
}

func TestNextTrackingLinkSiteHTTP(t *testing.T) {
	const site = "https://standalone.example.test"
	t.Setenv("WORK_LOGIN_ALLOWED_ORIGINS", site)
	p := newCheckProbe(t, true)
	newLink := func() reviewJSON { return reviewJSON{"provider_ref": p.lab.install, "intent_id": uuid.NewString()} }
	p.linkFrom("", p.token["L"], "https://elsewhere.example.test", "same-origin", newLink(), 403)
	p.linkFrom("", p.token["L"], site, "cross-site", newLink(), 403)
	row := p.linkFrom("", p.token["L"], site, "same-origin", newLink(), 201)
	dest, e := url.Parse(row["authorization_url"].(string))
	require.NoError(t, e)
	require.Equal(t, site+"/my/workbench/connection-callback", dest.Query().Get("redirect_uri"))
	path := "/" + row["link_ref"].(string) + "/confirm"
	in := reviewJSON{"code": "accepted", "state": dest.Query().Get("state")}
	p.linkFrom(path, p.token["L"], "https://reviews.example.test", "same-origin", in, 404)
	var epoch int64
	require.NoError(t, p.pool.QueryRow(t.Context(), "SELECT token_version FROM users WHERE id=$1", p.user["L"]).Scan(&epoch))
	alternate, e := auth.GenerateTokenWithVersion(p.user["L"], p.cfg.JWTSecret, 30*time.Minute, epoch)
	require.NoError(t, e)
	require.NotEqual(t, p.token["L"], alternate)
	p.linkFrom(path, alternate, site, "same-origin", in, 403)
	p.linkFrom(path, p.token["L"], site, "same-origin", in, 200)
	p.count(1, "SELECT count(*) FROM work_check_connections WHERE actor=$1", p.user["L"])
}

func TestNextTrackingIsolationHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	tx, e := p.pool.Begin(t.Context())
	require.NoError(t, e)
	defer tx.Rollback(t.Context())
	require.NoError(t, workauthority.Isolate(t.Context(), tx))
	p.lab.linkPost(p.reviewProbe, "L", "", reviewJSON{"provider_ref": p.lab.install, "intent_id": uuid.NewString()}, 503)
	require.Equal(t, 503, p.lab.hook(p.reviewProbe, p.connection, uuid.NewString(), 0, "pull_request", true))
	require.Error(t, p.lab.pump(p.reviewProbe))
	p.lab.linkPost(p.reviewProbe, "L", "/"+p.connection+"/disconnect", reviewJSON{"version": 1}, 503)
	p.count(0, "SELECT count(*) FROM work_check_receipts WHERE connection_ref=$1", p.connection)
	p.count(1, "SELECT count(*) FROM work_check_connections WHERE id=$1 AND revoked_at IS NULL", p.connection)
	require.NoError(t, tx.Rollback(t.Context()))
	p.poll()
	p.checkHook(0)
}

func TestNextTrackingAnonymousSuiteHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	p.poll()
	delivery := uuid.NewString()
	require.Equal(t, 202, p.lab.hook(p.reviewProbe, p.connection, delivery, 0, "check_suite", true))
	require.Equal(t, 202, p.lab.hook(p.reviewProbe, p.connection, delivery, 0, "check_suite", true))
	p.count(2, "SELECT count(*) FROM work_check_targets WHERE group_id=$1 AND dirty_seq=covered_seq+1 AND freshness='syncing'", p.group)
}

func TestNextTrackingClearsOldReminderHTTP(t *testing.T) {
	p := newCheckProbe(t, true)
	p.track()
	p.poll()
	p.actNext(p.ack(p.targetRows()[0].(reviewJSON), checkClock(time.Now().Add(time.Hour))), 200)
	p.actNext(p.ack(p.targetRows()[1].(reviewJSON), checkClock(time.Now().Add(time.Hour))), 200)
	p.lab.set(0, func(r *checkLabTarget) { r.attempt++ })
	p.poll()
	p.count(1, "SELECT count(*) FROM work_target_contacts WHERE group_id=$1 AND remind_at IS NOT NULL", p.group)
	p.lab.revoke(p.reviewProbe, "L", p.connection)
	p.count(0, "SELECT count(*) FROM work_target_contacts WHERE group_id=$1 AND remind_at IS NOT NULL", p.group)
}
