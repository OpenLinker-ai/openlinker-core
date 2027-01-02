package runtime_test

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/interaction"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/stretchr/testify/require"
)

func TestInteractionAPRExactArguments(t *testing.T) {
	const raw = `{"n":9007199254740993,"nested":[-900719925474099312345,-0,0.123456789012345678901234567890,{"exp":1.2300e-12,"big":9.007199254740993E+15,"signed":-0.000,"str":"9007199254740993"},true,null]}`
	f, h, token := aprNew(t)
	want := aprJSON{}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	require.NoError(t, decoder.Decode(&want))
	for _, changed := range []string{strings.Replace(raw, "9007199254740993", "9007199254740992", 1), strings.Replace(raw, "1.2300e-12", "123.00E-14", 1)} {
		tool := aprTool()
		tool["arguments"] = json.RawMessage(raw)
		msg := f.submit(tool)
		response := h.worker(f, msg, 200)
		require.Equal(t, response["args_binding"], h.worker(f, msg, 200)["args_binding"])
		rows := h.web(token, "GET", "/pending-page", nil, 200)["items"].([]any)
		require.Len(t, rows, 1)
		ref := rows[0].(aprJSON)["id"].(string)
		for _, path := range []string{"/" + ref, ""} {
			result := h.send(h.request(token, "GET", aprRoot+path, nil))
			require.NoError(t, result.err)
			require.Equal(t, 200, result.code)
			decoder = json.NewDecoder(bytes.NewReader(result.data))
			decoder.UseNumber()
			var detail aprJSON
			require.NoError(t, decoder.Decode(&detail))
			if path == "" {
				detail = detail["items"].([]any)[0].(aprJSON)
			}
			require.Equal(t, response["args_binding"], detail["args_binding"])
			require.Equal(t, want, detail["arguments"])
		}
		tool["arguments"] = json.RawMessage(changed)
		h.worker(f, msg, 409)
		h.web(token, "GET", "/"+ref, nil, 404)
		aprVerifyReceipt(t, h.web(token, "GET", "/"+ref+"/receipt", nil, 200), ref, "approval", "canceled", "unknown", "not_applicable")
	}
	t.Log("W04 exact integer, decimal, exponent spelling, signed zero and nested JSON types preserved in both details and bound to the request")
}

func TestInteractionAPRIsolateFence(t *testing.T) {
	f, h, token := aprNew(t)
	ctx := t.Context()
	_, _, d := aprSubmit(t, f, h)
	msg, wire, answered := aprSubmit(t, f, h)
	h.web(token, "POST", "/"+answered["id"].(string)+"/answer", aprAnswer(answered, "approve"), 200)
	path := "/" + d["id"].(string)
	tx, err := f.pool.Begin(ctx)
	require.NoError(t, err)
	defer tx.Rollback(ctx)
	require.NoError(t, workauthority.Isolate(ctx, tx))
	for _, route := range []string{path, "/pending-page", "/receipts", "/" + answered["id"].(string) + "/receipt"} {
		h.web(token, "GET", route, nil, 503)
	}
	h.web(token, "POST", path+"/answer", aprAnswer(d, "deny"), 503)
	h.worker(f, interactionPoll(msg, wire, "ack"), 503)
	h.worker(f, f.submit(aprTool()), 503)
	require.Error(t, aprService(f).Reconcile(ctx))
	require.Equal(t, 1, aprCount(t, f, "SELECT count(*) FROM interaction_requests WHERE status='pending'"))
	require.Equal(t, 1, aprCount(t, f, "SELECT count(*) FROM interaction_receipts WHERE ack_state='pending'"))
	require.NoError(t, tx.Rollback(ctx))
	h.web(token, "POST", path+"/answer", aprAnswer(d, "deny"), 200)
	h.worker(f, interactionPoll(msg, wire, "ack"), 200)
	admitted, err := workauthority.Admit(ctx, f.pool)
	require.NoError(t, err)
	f.setAuthority("on", false, true)
	f.setAuthority("on", true, true)
	raw, err := json.Marshal(f.submit(aprTool()))
	require.NoError(t, err)
	var fresh interaction.Message
	require.NoError(t, interaction.Decode(bytes.NewReader(raw), &fresh))
	instance := aprService(f)
	origin := interaction.Origin{CredentialID: f.principal.CredentialID, AttachmentID: f.principal.AttachmentID}
	_, err = instance.Exchange(admitted, origin, fresh)
	require.Error(t, err)
	require.Zero(t, aprCount(t, f, "SELECT count(*) FROM interaction_requests WHERE request_id=$1", fresh.RequestID))
	_, err = instance.Exchange(ctx, origin, fresh)
	require.NoError(t, err)
	t.Log("C06 isolated while verified, after rollback, and previously admitted context across recovery generation checked")
}

func TestInteractionAPRDisabledWhileUnready(t *testing.T) {
	f, h, token := aprNew(t)
	msg, wire, d := aprSubmit(t, f, h)
	ref := d["id"].(string)
	h.web(token, "POST", "/"+ref+"/answer", aprAnswer(d, "approve"), 200)
	_, _, pending := aprSubmit(t, f, h)
	old := pending["id"].(string)
	f.setAuthority("on", true, false)
	f.setAuthority("disabled", true, false)
	f.setAuthority("on", true, false)
	h.web(token, "GET", "/"+ref+"/receipt", nil, 503)
	f.setAuthority("on", true, true)
	h.web(token, "GET", "/"+old, nil, 404)
	h.web(token, "POST", "/"+old+"/answer", aprAnswer(pending, "approve"), 409)
	h.worker(f, interactionPoll(msg, wire, "ack"), 409)
	aprVerifyReceipt(t, h.web(token, "GET", "/"+ref+"/receipt", nil, 200), ref, "approval", "approve", "unknown", "unknown")
	aprVerifyReceipt(t, h.web(token, "GET", "/"+old+"/receipt", nil, 200), old, "approval", "canceled", "unknown", "not_applicable")
	_, _, fresh := aprSubmit(t, f, h)
	h.web(token, "POST", "/"+fresh["id"].(string)+"/answer", aprAnswer(fresh, "deny"), 200)
}

func TestInteractionAPRLegacyWriteAndMissingHook(t *testing.T) {
	f, h, token := aprNew(t)
	msg, wire, d := aprSubmit(t, f, h)
	ref := d["id"].(string)
	otherMsg, otherWire, other := aprSubmit(t, f, h)
	old := other["id"].(string)
	aprSQL(t, f, `UPDATE interaction_requests SET status='answered',answered_at=clock_timestamp(),
answered_by=$2,decision=$3,answer=NULLIF($4,'') WHERE id=$1 AND status='pending'`, ref, f.owner, "approve", "")
	aprVerifyReceipt(t, h.web(token, "GET", "/"+ref+"/receipt", nil, 200), ref, "approval", "approve", "pending", "unknown")
	aprSQL(t, f, `ALTER TABLE interaction_requests DISABLE TRIGGER interaction_capture_receipt`)
	t.Cleanup(func() {
		_, err := f.pool.Exec(context.Background(), `ALTER TABLE interaction_requests ENABLE TRIGGER interaction_capture_receipt`)
		require.NoError(t, err)
	})
	answer := aprAnswer(other, "deny")
	rejected := h.send(h.request(token, "POST", aprRoot+"/"+old+"/answer", answer))
	require.Contains(t, []int{500, 503}, rejected.code)
	require.Equal(t, 1, aprCount(t, f, `SELECT count(*) FROM interaction_requests WHERE id=$1 AND status='pending'`, old))
	h.worker(f, interactionPoll(msg, wire, "ack"), 503)
	require.Equal(t, 1, aprCount(t, f, `SELECT count(*) FROM interaction_requests WHERE id=$1 AND status='answered'`, ref))
	h.worker(f, interactionPoll(otherMsg, otherWire, "abandon"), 503)
	require.Equal(t, 1, aprCount(t, f, `SELECT count(*) FROM interaction_requests WHERE id=$1 AND status='pending'`, old))
	aprSQL(t, f, `ALTER TABLE interaction_requests ENABLE TRIGGER interaction_capture_receipt`)
	h.worker(f, interactionPoll(msg, wire, "ack"), 200)
	aprVerifyReceipt(t, h.web(token, "GET", "/"+ref+"/receipt", nil, 200), ref, "approval", "approve", "delivered", "unknown")
	h.worker(f, interactionPoll(otherMsg, otherWire, "abandon"), 200)
	aprVerifyReceipt(t, h.web(token, "GET", "/"+old+"/receipt", nil, 200), old, "approval", "canceled", "unknown", "not_applicable")
}
