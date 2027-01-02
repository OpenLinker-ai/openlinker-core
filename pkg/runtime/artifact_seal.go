package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/internal/sessiontext"
)

type artifactAssembly struct {
	id                      uuid.UUID
	key, name, mode, reason string
	body                    strings.Builder
	final                   string
	parts, streamTail       int64
	hasFinal, last          bool
}

func (a *artifactAssembly) reject(reason string) {
	if a.reason == "" || a.reason == "ok" {
		a.reason = reason
	}
}

func (a *artifactAssembly) addStream(x artifactInput, seq int64) {
	a.parts++
	if x.reason != "ok" {
		a.reject(x.reason)
	}
	if !x.append {
		a.body.Reset()
	} else if a.last {
		a.reject("conflict")
	}
	if a.body.Len()+len(x.text) > MaxRuntimeEventPayloadBytes {
		a.reject("too_large")
	} else {
		a.body.WriteString(x.text)
	}
	a.name, a.streamTail, a.last = x.name, seq, x.last
}

func (a *artifactAssembly) addFinal(x artifactInput) {
	a.parts++
	if x.reason != "ok" {
		a.reject(x.reason)
	}
	if a.hasFinal && (a.final != x.text || a.name != x.name) {
		a.reject("conflict")
	}
	a.name, a.final, a.hasFinal = x.name, x.text, true
}

func (a *artifactAssembly) resolve() (string, string, string) {
	stream := a.streamTail > 0
	if a.mode == "response" {
		switch {
		case a.hasFinal && stream:
			a.mode = "both"
		case a.hasFinal:
			a.mode = "final_only"
		case stream:
			a.mode = "stream_only"
		}
	}
	switch a.mode {
	case "unverified":
		a.reject("unverified_source")
	case "final_only":
		if stream {
			a.reject("conflict")
		}
	case "stream_only":
		if a.hasFinal {
			a.reject("conflict")
		}
	case "both":
		if !stream || !a.hasFinal {
			a.reject("missing_tail")
		}
	}
	if stream && !a.last {
		a.reject("missing_tail")
	}
	body := a.body.String()
	if a.hasFinal {
		if stream && body != a.final {
			a.reject("conflict")
		}
		body = a.final
	}
	if body == "" {
		a.reject("incomplete")
	} else if !sessiontext.Safe(body) {
		a.reject("invalid_shape")
	}
	switch a.reason {
	case "", "ok":
		return body, "pending", "pending"
	case "too_large", "invalid_shape", "conflict":
		return "", a.reason, a.reason
	default:
		return "", "incomplete", a.reason
	}
}

func (s *artifactScope) loadStreams(ctx context.Context, tx pgx.Tx, items map[uuid.UUID]*artifactAssembly, missing map[string]bool) error {
	rows, err := tx.Query(ctx, `SELECT e.client_event_seq,e.payload,p.source_id,s.source_artifact_id,
		s.mode,p.reason,p.fingerprint,p.digest,p.sequence
		FROM run_events e
		LEFT JOIN runtime_artifact_parts p ON p.event_id=e.id AND p.origin='stream'
		LEFT JOIN runtime_artifact_sources s ON s.id=p.source_id AND s.run_id=e.run_id AND s.attempt_id=e.attempt_id
			AND s.deployment=$3 AND s.incarnation=$4
		WHERE e.run_id=$1 AND e.attempt_id=$2 AND e.event_type='run.artifact.delta'
		ORDER BY e.client_event_seq`, s.run, s.attempt, s.deployment, s.incarnation)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var payload map[string]any
		var seq int64
		var id *uuid.UUID
		var key, mode, reason *string
		var fingerprint, digest []byte
		var recorded *int64
		if err = rows.Scan(&seq, &payload, &id, &key, &mode, &reason, &fingerprint, &digest, &recorded); err != nil {
			return err
		}
		x := parseArtifactInput(payload, artifactDeltaDraftFromPayload(payload).Title, true)
		if id == nil || mode == nil || recorded == nil || reason == nil {
			missing[x.key] = true
			continue
		}
		a := items[*id]
		if a == nil {
			a = &artifactAssembly{id: *id, mode: *mode}
			if key != nil {
				a.key = *key
			}
			items[*id] = a
		}
		if *reason != "ok" {
			a.reject(*reason)
		} else if *recorded != seq || x.key != a.key || !bytes.Equal(digest, x.digest[:]) || !bytes.Equal(fingerprint, x.fingerprint[:]) {
			a.reject("conflict")
		}
		a.addStream(x, seq)
	}
	if err = rows.Err(); err != nil || len(items) == 0 {
		return err
	}
	_, err = tx.Exec(ctx, `WITH numbered AS (
		SELECT p.source_id,p.sequence,p.append,row_number() OVER (PARTITION BY p.source_id ORDER BY p.sequence) n
		FROM runtime_artifact_parts p JOIN runtime_artifact_sources s ON s.id=p.source_id
		WHERE s.run_id=$1 AND s.attempt_id=$2 AND s.incarnation=$3 AND p.origin='stream' AND s.state='pending'
	), generations AS (
		SELECT source_id,sequence,1+count(*) FILTER(WHERE n>1 AND NOT append)
			OVER (PARTITION BY source_id ORDER BY sequence) generation FROM numbered
	) UPDATE runtime_artifact_parts p SET generation=g.generation FROM generations g
		WHERE p.source_id=g.source_id AND p.sequence=g.sequence AND p.origin='stream' AND p.generation<>g.generation`, s.run, s.attempt, s.incarnation)
	return err
}

func (s *artifactScope) seal(ctx context.Context, tx pgx.Tx, a *artifactAssembly, tail int64) (bool, error) {
	body, state, reason := a.resolve()
	var digest []byte
	if state == "pending" {
		sum := sha256.Sum256([]byte(body))
		digest = sum[:]
		if !a.hasFinal {
			_, err := tx.Exec(ctx, `INSERT INTO run_artifacts AS original(run_id,source_artifact_id,artifact_type,visibility,title,content)
				VALUES($1,$2,'text','shared',$3,jsonb_build_object('artifact_id',$2::text,'streamed',true,'complete',true,
					'text',$4::text,'parts',jsonb_build_array(jsonb_build_object('type','text','text',$4::text))))
				ON CONFLICT (run_id,source_artifact_id) WHERE source_artifact_id IS NOT NULL DO UPDATE SET
				artifact_type='text',visibility='shared',title=EXCLUDED.title,content=EXCLUDED.content,
				file_uri=NULL,file_name=NULL,file_sha256=NULL,mime_type=NULL,file_size_bytes=NULL
				WHERE original.artifact_type<>'text' OR original.visibility<>'shared' OR original.title<>EXCLUDED.title
				OR original.content->>'text' IS DISTINCT FROM $4 OR original.content->'complete' IS DISTINCT FROM 'true'::jsonb`,
				s.run, a.key, a.name, body)
			if err != nil {
				return false, err
			}
		}
	}
	var artifact *uuid.UUID
	if a.key != "" {
		var matches bool
		err := tx.QueryRow(ctx, `SELECT id,COALESCE(artifact_type='text' AND visibility='shared' AND file_uri IS NULL
			AND jsonb_typeof(content->'text')='string' AND content->>'text'=$3,false)
			FROM run_artifacts WHERE run_id=$1 AND source_artifact_id=$2 FOR UPDATE`, s.run, a.key, body).Scan(&artifact, &matches)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return false, err
		}
		if state == "pending" && !matches {
			state, reason = "incomplete", "unverified_source"
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE runtime_artifact_sources SET artifact_id=$2,name=$3,mode=$4,
		state=$5,reason=$6,expected_tail=$7,part_count=$8,stream_tail=NULLIF($9::bigint,0),digest=$10
		WHERE id=$1 AND state='pending' AND expected_tail IS NULL`, a.id, artifact, a.name, a.mode, state, reason, tail, a.parts, a.streamTail, digest)
	return state == "pending" && tag.RowsAffected() == 1, err
}

func sealRuntimeArtifacts(ctx context.Context, tx pgx.Tx, request RuntimeResultRequest) (bool, error) {
	finals := artifactItems(request.Output)
	if request.FinalClientEventSeq == 0 && len(finals) == 0 {
		return false, nil
	}
	scope, err := artifactScopeFor(ctx, tx, request.AttemptIdentity)
	if scope == nil {
		return false, err
	}
	items := map[uuid.UUID]*artifactAssembly{}
	missing := map[string]bool{}
	if request.FinalClientEventSeq > 0 {
		if err = scope.loadStreams(ctx, tx, items, missing); err != nil {
			return false, err
		}
	}
	for i, raw := range finals {
		x := artifactFinalInput(raw, i+1)
		id, err := scope.persist(ctx, tx, x, nil, int64(i+1))
		if err != nil {
			return false, err
		}
		if id == uuid.Nil {
			continue
		}
		a := items[id]
		if a == nil {
			a = &artifactAssembly{id: id, key: x.key, mode: scope.mode}
			items[id] = a
		}
		a.addFinal(x)
	}
	publish := false
	for _, a := range items {
		if missing[a.key] || a.mode != scope.mode {
			a.reject("unverified_source")
		}
		pending, err := scope.seal(ctx, tx, a, request.FinalClientEventSeq)
		if err != nil {
			return false, err
		}
		publish = publish || pending
	}
	return publish, nil
}
