-- name: ListAgentConnectionSummaries :many
WITH requested AS (
    SELECT DISTINCT unnest(sqlc.arg(agent_ids)::uuid[]) AS agent_id
), attached AS (
    SELECT s.agent_id,
           s.features @> ARRAY['collab_callers.v1']::text[] AS accepts_collaboration,
           (s.status = 'active' AND n.status = 'active') AS accepting,
           (
               s.status = 'active'
               AND s.inflight < s.capacity
               AND n.status = 'active'
               AND n.inflight < n.capacity
           ) AS free
    FROM runtime_sessions s
    JOIN runtime_nodes n
      ON n.node_id = s.node_id
    JOIN agent_tokens t
      ON t.id = s.credential_id
     AND t.agent_id = s.agent_id
    JOIN runtime_wire_contracts wire
      ON wire.runtime_contract_id = s.runtime_contract_id
     AND wire.runtime_contract_digest = s.runtime_contract_digest
     AND wire.support_tier IN ('current', 'previous')
    WHERE s.agent_id = ANY(sqlc.arg(agent_ids)::uuid[])
      AND s.status IN ('active', 'draining')
      AND s.attached_core_instance_id IS NOT NULL
      AND s.disconnected_at IS NULL
      AND s.protocol_version = 2
      AND s.runtime_contract_id = 'openlinker.runtime.v2'
      AND s.features @> ARRAY[
          'lease_fence',
          'assignment_confirm',
          'renew',
          'resume',
          'event_ack',
          'result_ack',
          'cancel',
          'persistent_spool'
      ]::text[]
      AND n.status IN ('active', 'draining')
      AND n.revoked_at IS NULL
      AND n.protocol_version = s.protocol_version
      AND n.runtime_contract_id = s.runtime_contract_id
      AND n.runtime_contract_digest = s.runtime_contract_digest
      AND n.device_certificate_serial = s.device_certificate_serial
      AND n.node_version = s.node_version
      AND n.features @> s.features
      AND s.features @> n.features
      AND t.status = 'active_runtime'
      AND t.revoked_at IS NULL
      AND t.scopes @> ARRAY['agent:pull']::text[]
      AND (t.expires_at IS NULL OR t.expires_at > clock_timestamp())
      AND EXISTS (
          SELECT 1
          FROM runtime_session_attachments attachment
          WHERE attachment.runtime_session_id = s.runtime_session_id
            AND attachment.core_instance_id = s.attached_core_instance_id
            AND attachment.detached_at IS NULL
      )
)
SELECT requested.agent_id,
       count(attached.agent_id)::int AS attached_sessions,
       (count(*) FILTER (WHERE attached.accepting))::int AS accepting_sessions,
       (count(*) FILTER (WHERE attached.free))::int AS free_sessions,
       (count(*) FILTER (WHERE attached.accepts_collaboration))::int AS collaboration_sessions,
       (count(*) FILTER (WHERE attached.accepts_collaboration AND attached.accepting))::int AS collaboration_accepting,
       (count(*) FILTER (WHERE attached.accepts_collaboration AND attached.free))::int AS collaboration_free
FROM requested
LEFT JOIN attached ON attached.agent_id = requested.agent_id
GROUP BY requested.agent_id;

-- name: GetAgentOwnerSettings :one
SELECT agent_id, offline_wait_seconds, created_at, updated_at
FROM agent_owner_settings
WHERE agent_id = $1;

-- name: UpsertAgentOfflineWaitSeconds :one
INSERT INTO agent_owner_settings (agent_id, offline_wait_seconds)
SELECT owned.id, $2
FROM agents owned
WHERE owned.id = $1 AND owned.creator_id = $3
ON CONFLICT (agent_id) DO UPDATE
SET offline_wait_seconds = EXCLUDED.offline_wait_seconds,
    updated_at = now()
RETURNING agent_id, offline_wait_seconds, created_at, updated_at;

-- name: GetRunWaitingReason :one
SELECT COALESCE(payload->>'waiting_reason', '')::text AS waiting_reason
FROM run_events
WHERE run_id = $1
  AND event_type IN ('run.dispatch.pending', 'run.dispatch.waiting_runtime')
ORDER BY sequence ASC
LIMIT 1;
