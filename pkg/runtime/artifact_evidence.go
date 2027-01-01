package runtime

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type artifactScope struct {
	deployment   uuid.UUID
	incarnation  int64
	run, attempt uuid.UUID
	mode         string
}

func RuntimeArtifactStorage(ctx context.Context, tx pgx.Tx) (bool, error) {
	var n int
	err := tx.QueryRow(ctx, `SELECT num_nonnulls(to_regclass('public.runtime_artifact_sources'),
		to_regclass('public.runtime_artifact_parts'),to_regclass('public.runtime_artifact_publications'),
		to_regclass('public.runtime_artifact_corrections'))`).Scan(&n)
	if err != nil || n == 0 {
		return false, err
	}
	if n != 4 {
		return false, errors.New("runtime artifact storage incomplete")
	}
	return true, nil
}

func artifactScopeFor(ctx context.Context, tx pgx.Tx, identity RuntimeAttemptIdentity) (*artifactScope, error) {
	if ready, err := RuntimeArtifactStorage(ctx, tx); !ready {
		return nil, err
	}
	s := &artifactScope{run: identity.RunID, attempt: identity.AttemptID, mode: "unverified"}
	var executor string
	var features []string
	err := tx.QueryRow(ctx, `SELECT m.deployment,m.incarnation,a.executor_type,rs.features
		FROM work_mode m JOIN work_session_turns t ON t.run_id=$1 AND NOT t.legacy
		JOIN work_sessions w ON w.id=t.session_id AND w.reserved AND w.owner_id=t.executor_id
		JOIN runs r ON r.id=t.run_id AND r.user_id=w.owner_id AND r.agent_id=w.agent_id
		JOIN run_attempts a ON a.run_id=r.id AND a.id=$2 AND a.agent_id=r.agent_id
		LEFT JOIN runtime_sessions rs ON rs.runtime_session_id=a.runtime_session_id AND rs.agent_id=a.agent_id
		WHERE m.singleton AND m.ready AND m.verified AND m.mode<>'blocked' AND m.extensions->>'sessions' IN ('on','finishing')
		FOR SHARE OF m`, s.run, s.attempt).Scan(&s.deployment, &s.incarnation, &executor, &features)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if executor == "core_http" {
		s.mode = "response"
		return s, nil
	}
	if feature := artifactTextFeature(features); feature != "" {
		s.mode = feature[len("artifact_text.") : len(feature)-len(".v1")]
	}
	return s, nil
}

func artifactTextFeature(features []string) string {
	var selected string
	for _, feature := range features {
		switch feature {
		case "artifact_text.final_only.v1", "artifact_text.stream_only.v1", "artifact_text.both.v1":
			if selected != "" {
				return ""
			}
			selected = feature
		}
	}
	return selected
}

func (s *artifactScope) persist(ctx context.Context, tx pgx.Tx, x artifactInput, event *uuid.UUID, seq int64) (uuid.UUID, error) {
	origin := "final"
	if event != nil {
		origin = "stream"
	}
	var id uuid.UUID
	err := tx.QueryRow(ctx, `WITH source AS (
		INSERT INTO runtime_artifact_sources AS old(deployment,incarnation,run_id,attempt_id,source_artifact_id,name,mode)
		VALUES($1,$2,$3,$4,NULLIF($5,''),$6,$7)
		ON CONFLICT(deployment,run_id,attempt_id,source_artifact_id) DO UPDATE SET
			mode=CASE WHEN old.mode=EXCLUDED.mode THEN old.mode ELSE 'unverified' END
		WHERE old.incarnation=EXCLUDED.incarnation AND old.expected_tail IS NULL
		RETURNING id)
		INSERT INTO runtime_artifact_parts(source_id,origin,sequence,event_id,append,last_chunk,digest,fingerprint,reason)
		SELECT id,$8,$9,$10,$11,$12,$13,$14,$15 FROM source RETURNING source_id`,
		s.deployment, s.incarnation, s.run, s.attempt, x.key, x.name, s.mode, origin, seq, event, x.append, x.last, x.digest[:], x.fingerprint[:], x.reason).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return uuid.Nil, nil
	}
	return id, err
}

func recordArtifactEvent(ctx context.Context, tx pgx.Tx, identity RuntimeAttemptIdentity, req RuntimeEventRequest, id uuid.UUID) error {
	scope, err := artifactScopeFor(ctx, tx, identity)
	if scope == nil {
		return err
	}
	x := parseArtifactInput(req.Payload, artifactDeltaDraftFromPayload(req.Payload).Title, true)
	_, err = scope.persist(ctx, tx, x, &id, req.ClientEventSeq)
	return err
}

func artifactFinalInput(value any, ordinal int) artifactInput {
	raw, _ := value.(map[string]any)
	return parseArtifactInput(raw, fmt.Sprintf("Artifact %d", ordinal), false)
}

func correctArtifactEvent(ctx context.Context, tx pgx.Tx, identity RuntimeAttemptIdentity, seq int64, fingerprint []byte, malformed bool) error {
	if ready, err := RuntimeArtifactStorage(ctx, tx); !ready {
		return err
	}
	_, err := tx.Exec(ctx, `SELECT runtime_artifact_close(s.id,'conflict')
		FROM runtime_artifact_sources s JOIN runtime_artifact_parts p ON p.source_id=s.id AND p.origin='stream'
		JOIN run_events e ON e.run_id=s.run_id AND e.attempt_id=s.attempt_id AND e.id=p.event_id
		WHERE s.run_id=$1 AND s.attempt_id=$2 AND p.sequence=$3 AND s.state IN ('pending','ok')
		AND (e.payload_fingerprint IS DISTINCT FROM $4 OR $5)`, identity.RunID, identity.AttemptID, seq, fingerprint, malformed)
	return err
}

func correctArtifactResult(ctx context.Context, tx pgx.Tx, r RuntimeResultRequest) error {
	if ready, err := RuntimeArtifactStorage(ctx, tx); !ready {
		return err
	}
	byKey := map[string][]artifactInput{}
	for i, v := range artifactItems(r.Output) {
		x := artifactFinalInput(v, i+1)
		byKey[x.key] = append(byKey[x.key], x)
	}
	rows, err := tx.Query(ctx, `SELECT id,source_artifact_id,mode,digest FROM runtime_artifact_sources
		WHERE run_id=$1 AND attempt_id=$2 AND state IN ('pending','ok') AND expected_tail IS NOT NULL
		ORDER BY id FOR UPDATE`, r.AttemptIdentity.RunID, r.AttemptIdentity.AttemptID)
	if err != nil {
		return err
	}
	defer rows.Close()
	var changed []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		var key, mode string
		var digest []byte
		if err = rows.Scan(&id, &key, &mode, &digest); err != nil {
			return err
		}
		inputs := byKey[key]
		conflict := (mode == "stream_only") != (len(inputs) == 0)
		for _, x := range inputs {
			if x.reason != "ok" || !bytes.Equal(digest, x.digest[:]) {
				conflict = true
			}
		}
		if conflict {
			changed = append(changed, id)
		}
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for _, id := range changed {
		if _, err = tx.Exec(ctx, "SELECT runtime_artifact_close($1,'conflict')", id); err != nil {
			return err
		}
	}
	return nil
}
