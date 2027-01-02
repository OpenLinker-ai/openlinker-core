package runtime

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const artifactPublicationSource = ` FROM runtime_artifact_sources s
	JOIN work_mode m ON m.singleton AND m.ready AND m.verified AND m.mode<>'blocked'
		AND m.extensions->>'sessions' IN ('on','finishing') AND (m.deployment,m.incarnation)=(s.deployment,s.incarnation)
	JOIN runs r ON r.id=s.run_id AND r.latest_attempt_id=s.attempt_id AND r.status='success' AND r.dispatch_state='terminal'
	JOIN run_attempts a ON a.run_id=s.run_id AND a.id=s.attempt_id AND a.outcome='success'
		AND a.finished_at IS NOT NULL AND a.result_id=r.result_id AND a.result_fingerprint=r.result_fingerprint
		AND a.final_client_event_seq=s.expected_tail AND a.last_client_event_seq=s.expected_tail
	JOIN run_artifacts o ON o.id=s.artifact_id AND o.run_id=s.run_id AND o.source_artifact_id=s.source_artifact_id
		AND o.artifact_type='text' AND o.visibility='shared' AND o.file_uri IS NULL
		AND jsonb_typeof(o.content->'text')='string' AND s.digest=sha256(convert_to(o.content->>'text','UTF8'))
	JOIN work_session_turns t ON t.run_id=s.run_id AND t.executor_id=r.user_id AND NOT t.legacy
	JOIN work_sessions w ON w.id=t.session_id AND w.owner_id=r.user_id AND w.agent_id=r.agent_id AND w.reserved
	JOIN work_accounts u ON u.user_id=w.owner_id AND u.epoch=w.owner_epoch AND u.eligible
	JOIN a2a_context_mappings x ON x.run_id=r.id AND x.user_id=r.user_id AND x.agent_id=r.agent_id AND x.root_context_id=w.root_context_id
	JOIN LATERAL (
		SELECT count(*) received,bool_and(v.reason='ok') valid,
			bool_or(v.origin='final' AND v.digest=s.digest) final,
			bool_or(v.origin='stream' AND v.sequence=s.stream_tail AND v.last_chunk) stream
		FROM runtime_artifact_parts v WHERE v.source_id=s.id
	) z ON z.received=s.part_count AND z.valid AND z.final=(s.mode IN ('final_only','both'))
		AND z.stream=(s.mode IN ('stream_only','both')) `

const artifactPublicationReady = ` AND s.state='pending' AND s.expected_tail IS NOT NULL
	AND (SELECT count(*) FROM run_events e WHERE e.run_id=s.run_id AND e.attempt_id=s.attempt_id
		AND e.client_event_seq BETWEEN 1 AND s.expected_tail)=s.expected_tail `

func publishArtifactRun(ctx context.Context, tx pgx.Tx, run uuid.UUID) error {
	_, err := tx.Exec(ctx, `WITH sealed AS MATERIALIZED (
		SELECT s.id,s.revision,s.digest,o.content->>'text' AS body`+artifactPublicationSource+`
		WHERE s.run_id=$1`+artifactPublicationReady+`
		ORDER BY s.id FOR SHARE OF m,r,a,o,w,u,t,x FOR UPDATE OF s
	), inserted AS (
		INSERT INTO runtime_artifact_publications(source_id,revision,body,size_bytes,digest)
		SELECT id,revision,body,octet_length(body),digest FROM sealed RETURNING source_id,revision
	) UPDATE runtime_artifact_sources s SET state='ok',reason='ok',projected_through=s.expected_tail
		FROM inserted p WHERE p.source_id=s.id AND p.revision=s.revision`, run)
	return err
}

func ReconcileRuntimeArtifacts(ctx context.Context, tx pgx.Tx) error {
	if ready, err := RuntimeArtifactStorage(ctx, tx); !ready {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT s.run_id`+artifactPublicationSource+`WHERE true`+artifactPublicationReady+`
		GROUP BY s.run_id ORDER BY min(s.created_at),s.run_id LIMIT 32`)
	if err != nil {
		return err
	}
	runs, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return err
	}
	for _, run := range runs {
		if err = publishArtifactRun(ctx, tx, run); err != nil {
			return err
		}
	}
	return nil
}

type SessionArtifact struct {
	ID         string
	Revision   int64
	Name, Body string
}

func ReadSessionArtifacts(ctx context.Context, tx pgx.Tx, run, session, owner string) ([]SessionArtifact, error) {
	if ready, err := RuntimeArtifactStorage(ctx, tx); !ready {
		return nil, err
	}
	rows, err := tx.Query(ctx, `SELECT s.id::text,s.revision,o.title,p.body`+artifactPublicationSource+`
		JOIN runtime_artifact_publications p ON p.source_id=s.id AND p.revision=s.revision
			AND p.size_bytes=octet_length(p.body) AND p.digest=s.digest AND p.digest=sha256(convert_to(p.body,'UTF8'))
		WHERE s.run_id=$1 AND w.id=$2 AND w.owner_id=$3 AND s.state='ok' AND s.projected_through=s.expected_tail
		ORDER BY o.created_at,o.id FOR SHARE OF m,r,a,o,w,u,t,x,s,p`, run, session, owner)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[SessionArtifact])
}
