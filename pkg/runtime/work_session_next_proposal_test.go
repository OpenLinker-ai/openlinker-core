package runtime_test

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"image"
	"image/color"
	"image/png"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func nextDescriptor(scope sessionJSON, raw []byte, media string) sessionJSON {
	return sessionJSON{"descriptor": sessionJSON{"size": len(raw), "media_type": media, "digest": nextSHA(raw), "purpose": "session_input", "audience_ref": scope["audience_ref"]}}
}

func (f *nextSessionWeb) reserve(raw []byte, media string) string {
	f.t.Helper()
	s := f.view(f.proposer, f.path()+"/scope")
	res := f.actionNext(f.proposer, "proposal.reserve", f.path()+"/proposal-uploads", f.target(), s["revision"].(string), nextDescriptor(s, raw, media), 201)
	return res["upload_id"].(string)
}

func (f *nextSessionWeb) uploadInfo(uid string) sessionJSON {
	f.t.Helper()
	return f.view(f.proposer, "/proposal-uploads/"+uid)
}
func (f *nextSessionWeb) segment(uid string, index int, data []byte) func() *httptest.ResponseRecorder {
	f.t.Helper()
	row := f.uploadInfo(uid)["chunks"].([]any)[index].(sessionJSON)
	require.EqualValues(f.t, index, row["index"])
	require.EqualValues(f.t, index<<20, row["offset"])
	require.EqualValues(f.t, len(data), row["size"])
	part := strconv.Itoa(index)
	return f.prepareNext(f.proposer, "proposal.chunk", "/proposal-uploads/"+uid+"/chunks/"+part, sessionJSON{"upload_id": uid, "index": part}, row["revision"].(string), sessionJSON{"descriptor": sessionJSON{"offset": index << 20, "size": len(data), "digest": nextSHA(data)}}, data)
}
func (f *nextSessionWeb) uploadAction(uid, action string, input sessionJSON) func() *httptest.ResponseRecorder {
	f.t.Helper()
	u := f.uploadInfo(uid)
	return f.prepareNext(f.proposer, "proposal."+action, "/proposal-uploads/"+uid+"/"+action, sessionJSON{"upload_id": uid}, u["revision"].(string), input)
}

func (f *nextSessionWeb) uploadMaterial(raw []byte, media string) string {
	f.t.Helper()
	uid := f.reserve(raw, media)
	for start := 0; start < len(raw); start += 1 << 20 {
		part := f.segment(uid, start>>20, raw[start:min(len(raw), start+1<<20)])
		res := f.result(part(), 200)["result"].(sessionJSON)
		require.Equal(f.t, true, res["received"])
		require.Equal(f.t, res, f.result(part(), 200)["result"])
	}
	complete := f.uploadAction(uid, "complete", sessionJSON{"digest": nextSHA(raw)})
	res := f.result(complete(), 200)["result"].(sessionJSON)
	require.Equal(f.t, res, f.result(complete(), 200)["result"])
	info := f.uploadInfo(uid)
	require.Equal(f.t, "ready", info["state"])
	require.Equal(f.t, res["file_ref"], info["file_ref"])
	require.Zero(f.t, f.count("SELECT count(*) FROM work_proposal_chunks WHERE upload_id=$1", uid))
	return res["file_ref"].(string)
}

func (f *nextSessionWeb) proposeFiles(text string, files ...string) string {
	f.t.Helper()
	s := f.view(f.proposer, f.path()+"/scope")
	payload := sessionJSON{"text": text, "purpose": "session_input", "file_refs": files, "audience_ref": s["audience_ref"]}
	res := f.actionNext(f.proposer, "proposal.create", f.path()+"/file-proposals", f.target(), s["revision"].(string), payload, 201)
	require.Equal(f.t, "Q1", res["revision"])
	return res["proposal_id"].(string)
}

func (f *nextSessionWeb) proposalCommand(actor uuid.UUID, pid, kind string, input sessionJSON) func() *httptest.ResponseRecorder {
	f.t.Helper()
	route := kind
	if kind == "preview" {
		route = "previews"
	}
	return f.prepareNext(actor, "proposal."+kind, f.path()+"/file-proposals/"+pid+"/"+route, sessionJSON{"session_id": f.session, "proposal_id": pid}, "Q1", input)
}

func (f *nextSessionWeb) proposalPreview(pid string) sessionJSON {
	f.t.Helper()
	preview := f.proposalCommand(f.owner, pid, "preview", sessionJSON{})
	first := f.result(preview(), 201)["result"].(sessionJSON)
	require.NotEmpty(f.t, first["display"])
	display := first["display"].(sessionJSON)
	require.Equal(f.t, "session_input", display["purpose"])
	require.Equal(f.t, f.scope()["members"], display["members"])
	require.NotEmpty(f.t, display["files"])
	require.NotContains(f.t, f.result(preview(), 200)["result"], "display")
	return first
}

func (f *nextSessionWeb) adoptFiles(pid string) string {
	f.t.Helper()
	preview := f.proposalPreview(pid)
	submit := f.proposalCommand(f.owner, pid, "adopt", sessionJSON{"preview_ref": preview["preview_ref"]})
	out := f.result(submit(), 201)
	require.Equal(f.t, out["result"], f.result(submit(), 200)["result"])
	require.Equal(f.t, out["result"], f.view(f.owner, "/operations/"+out["op_ref"].(string))["result"])
	return out["result"].(sessionJSON)["turn_id"].(string)
}

func (f *nextSessionWeb) material(actor uuid.UUID, fid string) []byte {
	f.t.Helper()
	read := f.view(actor, f.path()+"/materials/"+fid)
	raw, err := base64.StdEncoding.DecodeString(read["data_base64"].(string))
	require.NoError(f.t, err)
	require.Equal(f.t, nextSHA(raw), read["digest"])
	require.EqualValues(f.t, len(raw), read["size"])
	return raw
}

func nextTestPNG(t *testing.T, tag string) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, 3, 2))
	img.Set(0, 0, color.NRGBA{G: 170, A: 255})
	var data bytes.Buffer
	require.NoError(t, png.Encode(&data, img))
	raw := data.Bytes()
	if tag == "" {
		return raw
	}
	metadata := []byte("private\x00old metadata marker")
	chunk := make([]byte, len(metadata)+12)
	binary.BigEndian.PutUint32(chunk, uint32(len(metadata)))
	copy(chunk[4:], tag)
	copy(chunk[8:], metadata)
	binary.BigEndian.PutUint32(chunk[len(chunk)-4:], crc32.ChecksumIEEE(chunk[4:len(chunk)-4]))
	return bytes.Join([][]byte{raw[:33], chunk, raw[33:]}, nil)
}

func TestWorkSessionNextProposalUploadValidationAndCancellation(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	f.active()
	s := f.scope()
	rev := s["revision"].(string)
	raw := []byte("text\n主题")
	d := nextDescriptor(s, raw, "text/plain")
	f.deny(f.issueNext(f.observer, "proposal.reserve", f.target(), rev, d))
	f.deny(f.issueNext(f.owner, "proposal.reserve", f.target(), rev, d))
	for field, value := range (sessionJSON{"size": 0, "media_type": "text/html", "digest": "A123", "name": "unsafe", "purpose": "other", "audience_ref": uuid.NewString()}) {
		input := nextDescriptor(s, raw, "text/plain")
		input["descriptor"].(sessionJSON)[field] = value
		f.deny(f.issueNext(f.proposer, "proposal.reserve", f.target(), rev, input))
	}
	delete(d["descriptor"].(sessionJSON), "size")
	f.deny(f.issueNext(f.proposer, "proposal.reserve", f.target(), rev, d))
	d["descriptor"].(sessionJSON)["size"] = (10 << 20) + 1
	f.deny(f.issueNext(f.proposer, "proposal.reserve", f.target(), rev, d))
	uid := f.reserve(raw, "text/plain")
	f.deny(f.next(f.owner, "GET", "/proposal-uploads/"+uid, nil, nil))
	f.deny(f.issueNext(f.proposer, "proposal.complete", sessionJSON{"upload_id": uid}, f.uploadInfo(uid)["revision"].(string), sessionJSON{"digest": nextSHA(raw)}))
	part := f.segment(uid, 0, raw)
	different := f.segment(uid, 0, bytes.Repeat([]byte("x"), len(raw)))
	f.result(part(), 200)
	f.deny(different())
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_proposal_chunks WHERE upload_id=$1", uid))
	complete := f.uploadAction(uid, "complete", sessionJSON{"digest": nextSHA(raw)})
	cancel := f.uploadAction(uid, "cancel", sessionJSON{})
	f.result(cancel(), 200)
	f.result(cancel(), 200)
	f.deny(complete())
	require.Zero(t, f.count("SELECT count(*) FROM work_proposal_chunks WHERE upload_id=$1", uid))
	require.Zero(t, f.count("SELECT count(*) FROM work_material_uses WHERE upload_id=$1 AND released_at IS NULL", uid))
	for _, bad := range []struct {
		media string
		body  []byte
	}{
		{"image/png", raw}, {"text/plain", nextTestPNG(t, "")}, {"text/plain", []byte{0xec, 0x80}},
		{"image/png", nextTestPNG(t, "acTL")}, {"image/png", append(nextTestPNG(t, ""), 1)}, {"text/plain", []byte("a\x00b")},
	} {
		u := f.reserve(bad.body, bad.media)
		f.result(f.segment(u, 0, bad.body)(), 200)
		receipt := f.uploadAction(u, "complete", sessionJSON{"digest": nextSHA(bad.body)})()
		f.deny(receipt)
		require.Nil(t, f.uploadInfo(u)["file_ref"])
	}
	require.Zero(t, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
}

func TestWorkSessionNextProposalVisibilityOrderAndRouting(t *testing.T) {
	f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
	author, observer := f.active()
	raw := []byte(strings.Repeat("a", 1<<20) + "\n实际尾段")
	a := f.uploadMaterial(raw, "text/plain")
	b := f.uploadMaterial(nextTestPNG(t, "tEXt"), "image/png")
	normalized := f.material(f.proposer, b)
	require.NotContains(t, string(normalized), "old metadata marker")
	_, err := png.Decode(bytes.NewReader(normalized))
	require.NoError(t, err)
	require.Equal(t, raw, f.material(f.proposer, a))
	f.deny(f.next(f.owner, "GET", f.path()+"/materials/"+a, nil, nil))
	s := f.scope()
	for _, files := range [][]string{{a, a}, {a, b, uuid.NewString()}, {}, {a, b, a, b}} {
		f.deny(f.issueNext(f.proposer, "proposal.create", f.target(), s["revision"].(string), sessionJSON{"text": "pending", "purpose": "session_input", "file_refs": files, "audience_ref": s["audience_ref"]}))
	}
	pid := f.proposeFiles("adoption text", b, a)
	path := f.path() + "/file-proposals/" + pid
	require.Equal(t, normalized, f.material(f.owner, b))
	require.Empty(t, f.read(f.owner, f.path())["proposals"])
	require.NotContains(t, fmt.Sprint(f.read(f.observer, f.path())), "adoption text")
	f.deny(f.next(f.observer, "GET", path, nil, nil))
	f.deny(f.next(f.observer, "GET", f.path()+"/materials/"+a, nil, nil))
	f.deny(f.next(f.proposer, "GET", "/sessions/"+uuid.NewString()+"/file-proposals/"+pid, nil, nil))
	list := f.view(f.owner, f.path()+"/file-proposals?limit=1")["items"].([]any)
	require.Len(t, list, 1)
	require.Equal(t, "files", list[0].(sessionJSON)["kind"])
	require.Equal(t, "Q1", list[0].(sessionJSON)["revision"])
	require.Equal(t, pid, list[0].(sessionJSON)["proposal_id"])
	full := f.view(f.owner, path)
	require.Equal(t, "adoption text", full["text"])
	require.Equal(t, b, full["files"].([]any)[0].(sessionJSON)["file_ref"])
	target := sessionJSON{"session_id": f.session, "proposal_id": pid}
	f.deny(f.ticket(f.proposer, "withdraw", target, "Q1", sessionJSON{}))
	f.deny(f.ticket(f.owner, "adopt", target, "Q1", sessionJSON{"text": "adoption text", "member_id": author}))
	f.deny(f.issueNext(f.owner, "proposal.preview", target, "Q2", sessionJSON{}))
	f.deny(f.issueNext(f.proposer, "proposal.preview", target, "Q1", sessionJSON{}))
	f.deny(f.issueNext(f.owner, "fresh.preview", f.target(), f.scope()["revision"].(string), sessionJSON{"message": "adoption text", "origin_turn": nil, "proposal_ref": pid}))
	withdraw := f.proposalCommand(f.proposer, pid, "withdraw", sessionJSON{})
	decline := f.proposalCommand(f.owner, pid, "decline", sessionJSON{})
	turn := f.adoptFiles(pid)
	f.deny(withdraw())
	f.deny(decline())
	require.Equal(t, 1, f.count(`SELECT count(*) FROM work_session_turns t JOIN runs r ON r.id=t.run_id WHERE t.id=$1 AND t.proposal_id=$2 AND t.proposer_id=$3 AND t.confirmer_id=$4 AND r.user_id=$4 AND r.input='{"message":"adoption text"}'`, turn, pid, f.proposer, f.owner))
	require.NotContains(t, f.scope()["resendable_turns"], turn)
	require.Equal(t, raw, f.material(f.observer, a))
	status := f.view(f.observer, f.path()+"/input-status/"+turn)
	require.Nil(t, status["run_id"])
	require.Equal(t, "confirmed", status["state"])
	require.Len(t, status["items"], 3)
	require.Equal(t, b, status["items"].([]any)[1].(sessionJSON)["file_ref"])
	require.Equal(t, a, status["items"].([]any)[2].(sessionJSON)["file_ref"])
	f.leave(f.observer, observer)
	f.deny(f.next(f.observer, "GET", f.path()+"/materials/"+a, nil, nil))
	require.Equal(t, raw, f.material(f.proposer, a))
	require.Equal(t, "withheld", f.view(f.owner, f.path()+"/input-status/"+turn)["state"])
	require.Zero(t, f.count("SELECT count(*) FROM work_input_ranges x JOIN work_material_uses u ON u.input_ref=x.input_ref WHERE u.run_id=$1", f.view(f.owner, f.path()+"/input-status/"+turn)["run_id"]))
}

func TestWorkSessionNextProposalWithdrawalRefusalAndScopeRace(t *testing.T) {
	for _, winner := range []string{"withdraw", "decline", "leave", "stale_s", "simultaneous"} {
		t.Run(winner, func(t *testing.T) {
			f := nextSessionTest(t, "fresh_session.v1", "readonly_input.v1")
			author, observer := f.active()
			file := f.uploadMaterial([]byte("release this"), "text/plain")
			pid := f.proposeFiles("only one", file)
			preview := f.proposalPreview(pid)
			send := f.proposalCommand(f.owner, pid, "adopt", sessionJSON{"preview_ref": preview["preview_ref"]})
			switch winner {
			case "withdraw":
				f.result(f.proposalCommand(f.proposer, pid, "withdraw", sessionJSON{})(), 200)
			case "decline":
				f.result(f.proposalCommand(f.owner, pid, "decline", sessionJSON{})(), 200)
			case "leave":
				f.leave(f.observer, observer)
			case "stale_s":
				f.propose(author, "independent")
			case "simultaneous":
				withdraw := f.proposalCommand(f.proposer, pid, "withdraw", sessionJSON{})
				done := make(chan int, 2)
				go func() { done <- withdraw().Code }()
				go func() { done <- send().Code }()
				a, b := <-done, <-done
				if a > b {
					a, b = b, a
				}
				require.Contains(t, []int{200, 201}, a)
				require.Contains(t, []int{404, 409, 410}, b)
				expect := 0
				if a == 201 {
					expect = 1
				}
				require.Equal(t, expect, f.count("SELECT count(*) FROM work_session_turns WHERE proposal_id=$1", pid))
				require.Equal(t, expect, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
				return
			}
			f.deny(send())
			require.Zero(t, f.count("SELECT count(*) FROM runs WHERE agent_id=$1", f.agent.id))
			require.Zero(t, f.count("SELECT count(*) FROM work_session_turns WHERE session_id=$1", f.session))
			require.Zero(t, f.count("SELECT count(*) FROM work_input_claims WHERE run_id IN (SELECT id FROM runs WHERE agent_id=$1)", f.agent.id))
			if winner != "stale_s" {
				f.deny(f.next(f.proposer, "GET", f.path()+"/materials/"+file, nil, nil))
			}
		})
	}
}

func (f *nextSessionWeb) inputAction(entry sessionJSON, action string, offset, length int) sessionJSON {
	return sessionJSON{"action": action, "attempt_identity": f.workerFixture.offer.AttemptIdentity, "input_ref": entry["input_ref"], "index": entry["index"], "offset": offset, "length": length}
}

func (f *nextSessionWeb) readAck(entry sessionJSON, offset int, expected []byte) {
	f.t.Helper()
	packet := f.inputAction(entry, "read", offset, len(expected))
	result := f.machine("readonly-inputs", packet, 200)
	raw, err := base64.StdEncoding.DecodeString(result["data"].(string))
	require.NoError(f.t, err)
	require.Equal(f.t, expected, raw)
	require.Equal(f.t, nextSHA(expected), result["sha256"])
	packet["action"] = "ack"
	packet["sha256"] = nextSHA([]byte("wrong"))
	f.machine("readonly-inputs", packet, 409)
	packet["sha256"] = result["sha256"]
	ack := f.machine("readonly-inputs", packet, 200)
	require.Equal(f.t, ack, f.machine("readonly-inputs", packet, 200))
	f.machine("readonly-inputs", f.inputAction(entry, "read", offset, len(expected)), 409)
}

func TestWorkSessionNextProposalRuntimeRangesAndIndependentCopy(t *testing.T) {
	for _, stop := range []string{"none", "after_first", "unknown", "before_offer", "stale_lease", "restore"} {
		t.Run(stop, func(t *testing.T) {
			config := runtime.DefaultRuntimeLeaseConfig()
			if stop == "stale_lease" {
				config.LeaseTTL = 2 * time.Second
			}
			f := nextSessionLeaseTest(t, config, "fresh_session.v1", "readonly_input.v1")
			_, observer := f.active()
			raw := []byte(strings.Repeat("T", (1<<20)+13))
			fid := f.uploadMaterial(raw, "text/plain")
			body := "use this"
			turn := f.adoptFiles(f.proposeFiles(body, fid))
			w := f.workerFixture
			if stop == "before_offer" {
				f.leave(f.observer, observer)
				offer, _ := w.leases.ClaimOffer(t.Context(), w.principal)
				require.Nil(t, offer)
				require.Equal(t, "withheld", f.view(f.owner, f.path()+"/input-status/"+turn)["state"])
				return
			}
			fresh := f.claimFresh(turn)
			require.Empty(t, w.offer.Input)
			require.NotContains(t, fmt.Sprint(w.offer.Metadata), body)
			require.Empty(t, fresh["history"])
			items := fresh["inputs"].([]any)
			require.Len(t, items, 2)
			text, file := items[0].(sessionJSON), items[1].(sessionJSON)
			require.Equal(t, nextSHA(raw), file["sha256"])
			require.Equal(t, nextSHA([]byte(body)), text["sha256"])
			require.EqualValues(t, len(raw), file["size_bytes"])
			packet := f.inputAction(text, "read", 0, len(body))
			f.machine("readonly-inputs", packet, 409)
			f.attest()
			f.machine("readonly-inputs", f.inputAction(file, "read", 0, 1<<20), 409)
			bad := w.offer.AttemptIdentity
			bad.FencingToken++
			packet["attempt_identity"] = bad
			f.machine("readonly-inputs", packet, 409)
			bad = w.offer.AttemptIdentity
			bad.AttemptID = uuid.New()
			packet["attempt_identity"] = bad
			f.machine("readonly-inputs", packet, 409)
			f.machine("readonly-inputs", f.inputAction(file, "verify", len(raw), 0), 409)
			f.readAck(text, 0, []byte(body))
			if stop == "after_first" {
				f.leave(f.observer, observer)
				f.machine("readonly-inputs", f.inputAction(file, "read", 0, 1<<20), 409)
				status := f.view(f.owner, f.path()+"/input-status/"+turn)
				require.EqualValues(t, len(body), status["items"].([]any)[0].(sessionJSON)["confirmed_bytes"])
				require.Zero(t, status["items"].([]any)[1].(sessionJSON)["authorized_bytes"])
				require.Equal(t, raw, f.material(f.proposer, fid))
				return
			}
			if stop == "restore" {
				f.execNext("UPDATE work_mode SET verified=false,incarnation=incarnation+1 WHERE singleton")
				f.machine("readonly-inputs", f.inputAction(file, "read", 0, 1<<20), 409)
				f.execNext("UPDATE work_mode SET verified=true WHERE singleton")
				f.machine("readonly-inputs", f.inputAction(file, "read", 0, 1<<20), 409)
				return
			}
			if stop == "unknown" {
				packet = f.inputAction(file, "read", 0, 1<<20)
				f.machine("readonly-inputs", packet, 200)
				f.machine("readonly-inputs", packet, 409)
				f.leave(f.observer, observer)
				status := f.view(f.owner, f.path()+"/input-status/"+turn)
				require.Equal(t, "unknown", status["state"])
				require.EqualValues(t, 1<<20, status["items"].([]any)[1].(sessionJSON)["authorized_bytes"])
				require.Zero(t, status["items"].([]any)[1].(sessionJSON)["confirmed_bytes"])
				return
			}
			if stop == "stale_lease" {
				require.Eventually(t, func() bool {
					return f.count("SELECT count(*) FROM run_attempts WHERE id=$1 AND lease_expires_at<=clock_timestamp()", w.offer.AttemptIdentity.AttemptID) == 1
				}, 5*time.Second, 20*time.Millisecond)
				f.machine("readonly-inputs", f.inputAction(file, "read", 0, 1<<20), 409)
				return
			}
			f.readAck(file, 0, raw[:1<<20])
			renewed, err := w.leases.RenewLease(t.Context(), w.principal, runtime.RunLeaseRenewPayload{AttemptIdentity: w.offer.AttemptIdentity, Capacity: 8, Inflight: 1})
			require.NoError(t, err)
			w.offer.AttemptIdentity = renewed.AttemptIdentity
			f.readAck(file, 1<<20, raw[1<<20:])
			f.machine("readonly-inputs", f.inputAction(file, "verify", len(raw), 0), 200)
			status := f.view(f.owner, f.path()+"/input-status/"+turn)
			require.Equal(t, "received", status["state"])
			require.EqualValues(t, len(raw), status["items"].([]any)[1].(sessionJSON)["confirmed_bytes"])
			require.Equal(t, 3, f.count(`SELECT count(*) FROM work_input_ranges x JOIN work_material_uses u ON x.input_ref=u.input_ref WHERE u.run_id=$1 AND x.acknowledged_at IS NOT NULL`, w.offer.AttemptIdentity.RunID))
			require.Equal(t, raw, f.material(f.observer, fid))
			f.execNext("UPDATE work_material_uses SET expires_at=clock_timestamp()-interval '1 microsecond' WHERE kind='input' AND run_id=$1", w.offer.AttemptIdentity.RunID)
			f.machine("readonly-inputs", f.inputAction(file, "verify", len(raw), 0), 409)
			require.Equal(t, raw, f.material(f.observer, fid))
			require.Eventually(t, func() bool {
				return f.count(`SELECT count(*) FROM work_material_uses WHERE run_id=$1 AND kind='copy' AND released_at IS NULL`, w.offer.AttemptIdentity.RunID) == 1
			}, time.Second, 10*time.Millisecond)
		})
	}
}
