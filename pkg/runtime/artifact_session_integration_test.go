package runtime_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const artifactBodyNext = " \n报告\t😀 {\"text\":\"literal\"} \n"

func artifactEndpointNext(t *testing.T, f *workSessionWeb, body string) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	f.agent.id = insertAgent(t, f.pool, f.owner, server.URL, 0, "approved")
}

func artifactRunNext(t *testing.T, f *workSessionWeb, response string) (string, uuid.UUID) {
	t.Helper()
	artifactEndpointNext(t, f, response)
	f.create()
	sent := f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "artifact case", "reference": nil})
	turn := sent["turn_id"].(string)
	var run uuid.UUID
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT run_id FROM work_session_turns WHERE id=$1", turn).Scan(&run))
	require.Eventually(t, func() bool {
		return f.count("SELECT count(*) FROM runs WHERE id=$1 AND status='success' AND result_id IS NOT NULL", run) == 1
	}, 5*time.Second, 10*time.Millisecond)
	return turn, run
}

func artifactLinksNext(t *testing.T, f *workSessionWeb, user uuid.UUID, turn string) map[string]string {
	t.Helper()
	detail := f.read(user, f.path())
	require.Len(t, detail["turns"], 1)
	row := detail["turns"].([]any)[0].(sessionJSON)
	require.Equal(t, turn, row["turn_id"])
	page := f.read(user, f.path()+"/turns?limit=1")
	require.Len(t, page["items"], 1)
	require.Equal(t, row, page["items"].([]any)[0])
	links := map[string]string{}
	for _, v := range row["files"].([]any) {
		item := v.(sessionJSON)
		require.Len(t, item, 3)
		require.Equal(t, "artifact", item["kind"])
		name := item["name"].(string)
		require.NotContains(t, links, name)
		links[name] = f.path() + "/turns/" + turn + "/files/" + item["file_id"].(string)
	}
	return links
}

func artifactCheckBytesNext(t *testing.T, f *workSessionWeb, user uuid.UUID, path, name, text string) {
	t.Helper()
	preview := f.read(user, path+"/preview")
	require.Equal(t, sessionJSON{"kind": "artifact", "file_id": path[strings.LastIndex(path, "/")+1:], "name": name, "text": text}, preview)
	download := f.request(user, "GET", path, nil, nil)
	require.Equal(t, 200, download.Code)
	require.Equal(t, []byte(text), download.Body.Bytes())
	require.Equal(t, "private, no-store", download.Header().Get("Cache-Control"))
	require.Equal(t, "nosniff", download.Header().Get("X-Content-Type-Options"))
	require.Contains(t, download.Header().Get("Content-Disposition"), "attachment")
	require.Contains(t, download.Header().Get("Content-Security-Policy"), "sandbox")
	require.Contains(t, download.Header().Get("Content-Type"), "application/octet-stream")
}

func artifactCheckClosedNext(t *testing.T, f *workSessionWeb, user uuid.UUID, paths ...string) {
	t.Helper()
	for _, path := range paths {
		got := f.request(user, "GET", path, nil, nil)
		require.Equal(t, 404, got.Code, path)
		require.Equal(t, "private, no-store", got.Header().Get("Cache-Control"))
		require.NotContains(t, got.Body.String(), "private-marker")
		require.NotContains(t, got.Body.String(), "literal")
	}
}

func TestArtifactNextLegacyGuard(t *testing.T) {
	f := newWorkSessionWeb(t)
	f.create()
	out := f.act(f.owner, "send", f.path()+"/messages", f.target(), "", sessionJSON{"text": "history", "reference": nil})
	turn := out["turn_id"].(string)
	var run uuid.UUID
	require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT run_id FROM work_session_turns WHERE id=$1", turn).Scan(&run))
	member := f.add(f.observer, "observer")
	paths := []string{}
	for _, item := range []struct{ name, body, visibility string }{
		{"string", `"plain"`, "shared"},
		{"object", `{"text":"plain"}`, "shared"},
		{"mixed", `{"text":"Public summary","args":"unshared"}`, "shared"},
		{"unfinished", `{"text":"draft","complete":false}`, "shared"},
		{"example", `{"text":"example"}`, "public_example"},
		{"hidden", `{"text":"private-marker"}`, "private"},
	} {
		id := uuid.New()
		_, err := f.pool.Exec(t.Context(), `INSERT INTO run_artifacts(id,run_id,artifact_type,title,content,visibility,source_artifact_id)
           VALUES($1,$2,'text',$3,$4::jsonb,$5,$3)`, id, run, item.name, item.body, item.visibility)
		require.NoError(t, err)
		path := f.path() + "/turns/" + turn + "/files/" + id.String()
		paths = append(paths, path)
		got := f.request(f.observer, "GET", path, nil, nil)
		t.Logf("legacy shape=%s status=%d bytes=%d", item.name, got.Code, got.Body.Len())
		if got.Code != 404 {
			t.Errorf("unverified %s was available", item.name)
		}
	}
	seen := artifactLinksNext(t, f, f.observer, turn)
	if len(seen) != 0 {
		t.Errorf("listed %d unverified artifacts", len(seen))
	}
	original, err := f.services.Runtime.ListRunArtifacts(t.Context(), f.owner, run)
	require.NoError(t, err)
	require.Len(t, original, 6)
	_, err = f.services.Runtime.ListRunArtifacts(t.Context(), f.observer, run)
	require.Error(t, err)
	f.act(f.owner, "remove", f.path()+"/members/"+member+"/remove", sessionJSON{"session_id": f.session, "member_id": member}, "G3", sessionJSON{})
	artifactCheckClosedNext(t, f, f.observer, paths...)
}

func TestArtifactNextSessionHTTP(t *testing.T) {
	f := newWorkSessionWeb(t)
	encoded, err := json.Marshal(artifactBodyNext)
	require.NoError(t, err)
	const response = `{"output":{"message":"ordinary output","artifacts":[
        {"artifact_type":"text","artifact_id":"string","title":"string.txt","visibility":"shared","content":TEXT},
        {"artifact_type":"text","artifact_id":"object","title":"object.txt","visibility":"shared","content":{"text":TEXT}},
        {"type":"text","artifact_id":"top","title":"top.txt","visibility":"shared","text":TEXT},
        {"type":"text","artifact_id":"same","title":"same.txt","visibility":"shared","text":TEXT,"content":{"text":TEXT}},
        {"type":"text","artifact_id":"mixed","title":"mixed.txt","visibility":"shared","content":{"text":"private-marker","args":"extra"}},
        {"type":"text","artifact_id":"bad","title":"bad.txt","visibility":"shared","content":{"text":12}},
        {"type":"text","artifact_id":"conflict","title":"conflict.txt","visibility":"shared","content":"left","text":"right"},
        {"type":"text","artifact_id":"duplicate","title":"duplicate.txt","visibility":"shared","content":{"text":"first","te\u0078t":"private-marker"}},
        {"type":"text","artifact_id":"badUTF","title":"badUTF.txt","visibility":"shared","content":{"text":"badBYTE"}},
        {"type":"text","artifact_id":"surrogate","title":"surrogate.txt","visibility":"shared","content":{"text":"\udc01"}},
        {"type":"text","artifact_id":"visibility","title":"visibility.txt","visibility":"private","visibility":"shared","text":"private-marker"},
        {"type":"text","artifact_id":"private","title":"private.txt","visibility":"private","text":"private-marker"},
        {"type":"text","artifact_id":"odd","title":"odd.txt","visibility":"other","text":"private-marker"},
        {"type":"text","artifact_id":"unspecified","title":"unspecified.txt","text":"private-marker"},
        {"type":"text","artifact_id":"example","title":"example.txt","visibility":"public_example","text":"private-marker"},
        {"type":"text","artifact_id":"file","title":"file.txt","visibility":"shared","text":"private-marker","file_uri":"https://example.invalid"},
        {"type":"text","artifact_id":"credential","title":"credential.txt","visibility":"shared","text":"olatt_private-marker"},
        {"type":"text","artifact_id":"not-complete","title":"not-complete.txt","visibility":"shared","complete":false,"text":"private-marker"},
        {"type":"text","artifact_id":"alternate","id":"another","title":"alternate.txt","visibility":"shared","text":"private-marker"},
        {"type":"text","artifact_id":"default","title":"default.txt","visibility":"shared","text":"private-marker"},
        {"type":"text","title":"absent.txt","visibility":"shared","text":"private-marker"},
        {"type":"text","artifact_id":" ","title":"empty.txt","visibility":"shared","text":"private-marker"},
        {"type":"json","artifact_id":"data","title":"data.json","visibility":"shared","content":{"text":"private-marker","args":"retained"}}
    ]}}`
	turn, run := artifactRunNext(t, f, strings.NewReplacer("TEXT", string(encoded), "BYTE", string([]byte{0xff})).Replace(response))
	member := f.add(f.observer, "observer")
	links := artifactLinksNext(t, f, f.observer, turn)
	require.Len(t, links, 4)
	for _, name := range []string{"string.txt", "object.txt", "top.txt", "same.txt"} {
		require.Contains(t, links, name)
		artifactCheckBytesNext(t, f, f.observer, links[name], name, artifactBodyNext)
		artifactCheckClosedNext(t, f, f.stranger, links[name], links[name]+"/preview")
	}
	require.NotContains(t, fmt.Sprint(f.read(f.observer, f.path())), "private-marker")
	statuses := f.path() + "/turns/" + turn + "/artifact-status"
	artifactCheckClosedNext(t, f, f.observer, statuses)
	owner := f.read(f.owner, statuses)
	states := map[string]any{}
	for _, v := range owner["items"].([]any) {
		item := v.(sessionJSON)
		states[item["name"].(string)] = item["state"]
		require.NotEmpty(t, item["item_ref"])
		require.NotEmpty(t, item["reason"])
		require.Equal(t, "/api/v1/runs/"+run.String()+"/artifacts", item["private_path"])
	}
	require.NotContains(t, fmt.Sprint(owner), "private-marker")
	for _, name := range []string{"string", "object", "top", "same"} {
		require.Equal(t, "ok", states[name+".txt"], name)
	}
	for _, name := range []string{"mixed", "bad", "duplicate", "badUTF", "surrogate", "visibility"} {
		require.Equal(t, "invalid_shape", states[name+".txt"], name)
	}
	require.Equal(t, "conflict", states["conflict.txt"])
	require.Equal(t, "incomplete", states["absent.txt"])
	ownerRaw, err := f.services.Runtime.ListRunArtifacts(t.Context(), f.owner, run)
	require.NoError(t, err)
	require.Len(t, ownerRaw, 23)
	for _, v := range ownerRaw {
		if v.SourceArtifactID == "object" || v.SourceArtifactID == "string" {
			require.Equal(t, artifactBodyNext, v.Content["text"])
		}
		if v.SourceArtifactID == "data" {
			require.Equal(t, "retained", v.Content["args"])
		}
		if v.SourceArtifactID == "example" {
			require.Equal(t, "public_example", v.Visibility)
		}
		if v.SourceArtifactID == "mixed" {
			require.Equal(t, "extra", v.Content["args"])
		}
	}
	f.act(f.owner, "remove", f.path()+"/members/"+member+"/remove", sessionJSON{"session_id": f.session, "member_id": member}, "G3", sessionJSON{})
	artifactCheckClosedNext(t, f, f.observer, f.path(), f.path()+"/turns", links["object.txt"], links["object.txt"]+"/preview")
	f.add(f.observer, "observer")
	renewed := artifactLinksNext(t, f, f.observer, turn)
	require.Len(t, renewed, 4)
	require.NotEqual(t, links["object.txt"], renewed["object.txt"])
	artifactCheckClosedNext(t, f, f.observer, links["object.txt"], links["object.txt"]+"/preview")
	artifactCheckBytesNext(t, f, f.observer, renewed["object.txt"], "object.txt", artifactBodyNext)
	_, err = f.pool.Exec(t.Context(), "UPDATE run_artifacts SET visibility='private' WHERE run_id=$1 AND source_artifact_id='object'", run)
	require.NoError(t, err)
	_, err = f.pool.Exec(t.Context(), "UPDATE run_artifacts SET visibility='shared' WHERE run_id=$1 AND source_artifact_id='object'", run)
	require.NoError(t, err)
	artifactCheckClosedNext(t, f, f.observer, renewed["object.txt"], renewed["object.txt"]+"/preview")
	_, err = f.pool.Exec(t.Context(), "DELETE FROM run_artifacts WHERE run_id=$1 AND source_artifact_id='string'", run)
	require.NoError(t, err)
	artifactCheckClosedNext(t, f, f.observer, renewed["string.txt"], renewed["string.txt"]+"/preview")
	require.Len(t, artifactLinksNext(t, f, f.observer, turn), 2)
	require.Equal(t, 2, f.count("SELECT count(*) FROM runtime_artifact_publications p JOIN runtime_artifact_sources s ON s.id=p.source_id WHERE s.run_id=$1", run))
}

func TestArtifactNextEndpointStream(t *testing.T) {
	f := newWorkSessionWeb(t)
	const response = `{"events":[
        {"event_type":"run.artifact.delta","payload":{"artifact_type":"text","artifact_id":"both","title":"both.txt","visibility":"shared","content":{"text":"  A"},"last_chunk":false}},
        {"event_type":"run.artifact.delta","payload":{"artifact_type":"text","artifact_id":"bad","visibility":"shared","content":"wrong","last_chunk":true}},
        {"event_type":"run.artifact.delta","payload":{"artifact_type":"text","artifact_id":"both","title":"both.txt","visibility":"shared","parts":[{"type":"text","text":"β\n"}],"last_chunk":true}},
        {"event_type":"run.artifact.delta","payload":{"artifact_type":"text","artifact_id":"stream","title":"stream.txt","visibility":"shared","content":"  Aβ\n","last_chunk":true}},
        {"event_type":"run.artifact.delta","payload":{"artifact_type":"text","artifact_id":"dupe","visibility":"shared","content":{"text":"X","text":"Y"},"last_chunk":true}},
        {"event_type":"run.artifact.delta","payload":{"artifact_type":"text","artifact_id":"append","visibility":"shared","text":"early","last_chunk":true}},
        {"event_type":"run.artifact.delta","payload":{"artifact_type":"text","artifact_id":"append","visibility":"shared","text":"late","last_chunk":true}},
        {"event_type":"run.artifact.delta","payload":{"artifact_type":"text","artifact_id":"incomplete","visibility":"shared","text":"draft","last_chunk":false}},
        {"event_type":"run.artifact.delta","payload":{"artifact_type":"text","artifact_id":"empty","visibility":"shared","text":"old","last_chunk":false}},
        {"event_type":"run.artifact.delta","payload":{"artifact_type":"text","artifact_id":"empty","visibility":"shared","append":false,"content":"","last_chunk":true}}
    ],"output":{"artifacts":[
        {"artifact_type":"text","artifact_id":"both","title":"both.txt","visibility":"shared","content":"  Aβ\n"},
        {"artifact_type":"text","artifact_id":"bad","visibility":"shared","content":"final"},
        {"artifact_type":"text","artifact_id":"incomplete","visibility":"shared","content":"draft"}
    ]}}`
	turn, run := artifactRunNext(t, f, response)
	f.add(f.observer, "observer")
	links := artifactLinksNext(t, f, f.observer, turn)
	require.Len(t, links, 2)
	for _, name := range []string{"both.txt", "stream.txt"} {
		require.Contains(t, links, name)
		artifactCheckBytesNext(t, f, f.observer, links[name], name, "  Aβ\n")
	}
	require.Equal(t, 1, f.count("SELECT count(*) FROM run_artifacts WHERE run_id=$1 AND source_artifact_id='empty' AND content->>'text'=''", run))
	require.Equal(t, 1, f.count("SELECT count(*) FROM runs WHERE id=$1 AND status='success'", run))
}

func TestArtifactNextTruncatedEndpoint(t *testing.T) {
	f := newWorkSessionWeb(t)
	event := `{"event_type":"run.status.changed","payload":{"status":"progress"}},`
	response := `{"events":[` + strings.Repeat(event, 50) + `{"event_type":"run.artifact.delta","payload":{"artifact_type":"text","visibility":"shared","artifact_id":"a","text":"other","last_chunk":true}}],"output":{"artifact":{"artifact_id":"a","type":"text","visibility":"shared","content":{"text":"unverified"}}}}`
	turn, _ := artifactRunNext(t, f, response)
	f.add(f.observer, "observer")
	require.Empty(t, artifactLinksNext(t, f, f.observer, turn))
}

func TestArtifactNextAmbiguousEnvelopes(t *testing.T) {
	const item = `{"artifact_type":"text","artifact_id":"guard","title":"guard.txt","visibility":"shared","content":{"text":"guard"}}`
	for _, raw := range []string{
		`{"output":{"artifacts":[]},"output":{"artifact":` + item + `}}`,
		`{"output":{"artifact":null,"arti\u0066act":` + item + `}}`,
		`{"events":[{"event_type":"run.artifact.delta","payload":{}}],"events":[],"output":{"artifact":` + item + `}}`,
		`{"output":{"artifact":` + item + `,"artifacts":[` + item + `]}}`,
	} {
		f := newWorkSessionWeb(t)
		turn, _ := artifactRunNext(t, f, raw)
		f.add(f.observer, "observer")
		require.Empty(t, artifactLinksNext(t, f, f.observer, turn))
	}
}

func TestArtifactNextOpaqueAndSafeText(t *testing.T) {
	f := newWorkSessionWeb(t)
	const raw = `{"output":{"artifacts":[
	    {"artifact_type":"text","artifact_id":"escaped","title":"escaped.txt","visibility":"shared","content":{"text":"\\ud800 \ud83d\ude00 \ufffd"}},
	    {"artifact_type":"text","artifact_id":"nul","title":"nul.txt","visibility":"shared","content":{"text":"bad\u0000text"}},
	    {"artifact_type":"text","artifact_id":"control","title":"control.txt","visibility":"shared","text":"bad\u202etext"},
	    {"artifact_type":"text","artifact_id":"foreign","title":"foreign.txt","visibility":"shared","text":"body","data":"secret"},
	    {"artifact_type":"text","artifact_id":"encoded","title":"encoded.txt","visibility":"shared","text":"%2Fapi%2Fv1%2Ffiles%2Ftoken"}
	]}}`
	turn, run := artifactRunNext(t, f, raw)
	f.add(f.observer, "observer")
	files := artifactLinksNext(t, f, f.observer, turn)
	require.Len(t, files, 1)
	artifactCheckBytesNext(t, f, f.observer, files["escaped.txt"], "escaped.txt", "\\ud800 😀 �")
	require.Equal(t, 1, f.count("SELECT count(*) FROM runtime_artifact_publications p JOIN runtime_artifact_sources s ON p.source_id=s.id WHERE s.run_id=$1", run))
	require.Equal(t, 422, f.request(f.observer, "GET", files["escaped.txt"]+"/preview?debug=1", nil, nil).Code)
	require.Equal(t, 422, f.request(f.owner, "GET", f.path()+"/turns/"+turn+"/artifact-status?raw=1", nil, nil).Code)
}
