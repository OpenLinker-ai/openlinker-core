package runtime_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func TestNextBatchNativeWebsocket(t *testing.T) {
	for _, name := range []string{"matching", "legacy", "ambiguous", "other_binding", "weakened_node", "weakened_session"} {
		t.Run(name, func(t *testing.T) {
			f := configuredBatchCore(t, true)
			f.enable()
			f.parent.connect(batchFeatures(false)...)
			first := f.children[0]
			replaced := name == "weakened_node" || name == "weakened_session"
			if replaced {
				first.connect(batchNativeFeatures(batchNativeOther())...)
			} else {
				first.connect(batchFeatures(true)...)
			}
			f.children[1].connect(batchFeatures(true)...)
			peer := f.workerFor(first.agent)
			offered := batchNativeFeatures(batchNativeProof)
			switch name {
			case "legacy":
				offered = offered[:4]
			case "ambiguous":
				offered = append(offered, batchNativeOther())
			case "other_binding":
				offered = batchNativeFeatures(batchNativeOther())
			}
			server := httptest.NewServer(f.echo)
			defer server.Close()
			conn, res, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+batchMachinePath+"ws", http.Header{"Authorization": []string{"Bearer " + peer.token}, runtime.RuntimeNodeIDHeader: []string{peer.node.String()}})
			if res != nil && res.Body != nil {
				res.Body.Close()
			}
			require.NoError(t, err)
			defer conn.Close()
			read := func(kind runtime.RuntimeMessageType) runtime.RuntimeEnvelope {
				t.Helper()
				require.NoError(t, conn.SetReadDeadline(time.Now().Add(8*time.Second)))
				var msg runtime.RuntimeEnvelope
				require.NoError(t, conn.ReadJSON(&msg))
				require.Equal(t, kind, msg.Type)
				return msg
			}
			require.NoError(t, sendDispatchIntegrationMessage(conn, runtime.RuntimeMessageHello, batchNativeHello(peer, offered, 1)))
			ready := decodePresenceObject(t, read(runtime.RuntimeMessageReady).Payload)
			if name == "legacy" || name == "ambiguous" {
				for _, key := range []string{batchReadonlyFeature, batchParentFeature, batchPendingFeature, batchNativeMarker, batchNativeProof, batchNativeOther()} {
					require.NotContains(t, ready["features"], key)
				}
			} else {
				require.Contains(t, ready["features"], batchNativeMarker)
				require.Contains(t, ready["features"], batchReadonlyFeature)
				require.Contains(t, ready["features"], offered[len(offered)-1])
			}
			if replaced {
				assertBatchNativeImmutable(peer, name == "weakened_node")
				f.exec("UPDATE runtime_native_bindings SET native_binding=$2 WHERE agent_id=$1", first.agent.id, batchNativeOther())
				f.exec("UPDATE runtime_delegation_targets x SET native_generation=b.generation FROM runtime_native_bindings b WHERE b.agent_id=x.target_agent_id AND x.target_agent_id=$1", first.agent.id)
			}
			f.begin()
			f.delegate()
			var expected uuid.UUID
			if name == "matching" {
				require.NoError(t, f.pool.QueryRow(t.Context(), "SELECT child_run_id FROM runtime_delegation_slots WHERE target_agent_id=$1", peer.agent.id).Scan(&expected))
			} else {
				expected = f.startRunID(f.actor, peer.agent.id, uuid.NewString())
			}
			assigned := read(runtime.RuntimeMessageRunAssigned)
			require.NoError(t, json.Unmarshal(assigned.Payload, &peer.offer))
			id := peer.offer.AttemptIdentity
			require.Equal(t, expected, id.RunID)
			auth := peer.offer.Metadata["_openlinker_runtime_authority"].(batchBody)
			if name == "matching" {
				require.Equal(t, "child", auth["delegation_batch"].(batchBody)["role"])
			} else {
				require.NotContains(t, auth, "delegation_batch")
				require.NotContains(t, string(assigned.Payload), "batch-input-")
			}
			require.NoError(t, sendDispatchIntegrationMessage(conn, runtime.RuntimeMessageAssignmentAck, runtime.RunAssignmentAckPayload{AttemptIdentity: id}, &assigned.MessageID))
			read(runtime.RuntimeMessageAssignmentConfirmed)
			require.NoError(t, sendDispatchIntegrationMessage(conn, runtime.RuntimeMessageRunResult, peer.result(true)))
			read(runtime.RuntimeMessageRunResultAck)
			if name != "matching" {
				first.accept("child")
				first.finish(first.result(true), 200)
				require.NotEqual(t, expected, first.offer.AttemptIdentity.RunID)
			}
			require.Equal(t, 1, f.number("SELECT count(*) FROM run_attempts a JOIN runtime_delegation_slots s ON s.child_run_id=a.run_id WHERE s.target_agent_id=$1 AND a.accepted_at IS NOT NULL AND a.result_id IS NOT NULL", first.agent.id))
		})
	}
}

func TestNextBatchNativeResumeSpool(t *testing.T) {
	for _, name := range []string{"same_binding", "lost_before_resume", "lost_after_resume"} {
		t.Run(name, func(t *testing.T) {
			f, w := batchNativeChild(t)
			old := w.session
			result := w.result(true)
			req := batchBody{"node_id": w.node, "agent_id": w.agent.id, "worker_id": "batch-" + w.node.String(), "runtime_session_id": old, "session_epoch": 1, "status": "offline", "reason": "test_disconnect"}
			w.request("sessions/"+old.String()+"/close", req, 204)
			w.session = uuid.New()
			w.attachment = ""
			ready := w.request("sessions", batchNativeHello(w, batchFeatures(true), 2), 200)
			w.attachment = ready["attachment_id"].(string)
			if name == "lost_before_resume" {
				batchNativeRotate(f, w)
				require.Equal(t, "lease_revoked", batchNativeResume(w, &result)["decision"])
				require.Zero(t, f.number("SELECT count(*) FROM runtime_resume_grants WHERE attempt_id=$1", w.offer.AttemptIdentity.AttemptID))
				return
			}
			require.Equal(t, "upload_spool_only", batchNativeResume(w, &result)["decision"])
			if name == "lost_after_resume" {
				batchNativeRotate(f, w)
				w.finish(result, 409)
				require.Equal(t, "lease_revoked", batchNativeResume(w, &result)["decision"])
				require.Zero(t, f.number("SELECT count(*) FROM run_attempts WHERE id=$1 AND result_id IS NOT NULL", w.offer.AttemptIdentity.AttemptID))
				return
			}
			w.finish(result, 200)
			require.Equal(t, 1, f.number("SELECT count(*) FROM run_attempts WHERE id=$1 AND result_id=$2", w.offer.AttemptIdentity.AttemptID, result.ResultID))
		})
	}
}
