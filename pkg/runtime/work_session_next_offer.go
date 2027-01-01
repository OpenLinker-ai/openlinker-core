package runtime

import (
	"context"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/internal/sessiontext"
)

type freshInput struct {
	Index  int       `json:"index"`
	Ref    uuid.UUID `json:"input_ref"`
	Media  string    `json:"media_type"`
	Size   int64     `json:"size_bytes"`
	Digest string    `json:"sha256"`
}

func freshPlain(text string) bool {
	return strings.TrimSpace(text) != "" && utf8.RuneCountInString(text) <= 4000 && sessiontext.Safe(text)
}

func (f freshExecution) history(ctx context.Context, tx pgx.Tx, run uuid.UUID) ([]map[string]string, error) {
	rows, err := tx.Query(ctx, `SELECT r.input->>'message',r.output->>'summary'
		FROM work_session_executions e JOIN runs r ON r.id=e.run_id
		WHERE e.session_id=$1 AND e.generation=$2 AND e.run_id<>$3 AND e.kind<>'files'
			AND e.started_at IS NOT NULL AND e.revoked_at IS NULL AND r.status='success'
			AND e.created_at<(SELECT created_at FROM work_session_executions WHERE run_id=$3)
			AND jsonb_typeof(r.output->'summary')='string' AND jsonb_typeof(r.input->'message')='string'
		ORDER BY e.created_at DESC,e.run_id DESC LIMIT 10`, f.session, f.generation, run)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var history []map[string]string
	size := 0
	for rows.Next() {
		var input, output string
		if err = rows.Scan(&input, &output); err != nil {
			return nil, err
		}
		size += len(input) + len(output)
		if !freshPlain(input) || !freshPlain(output) || size > 64<<10 {
			break
		}
		history = append(history, map[string]string{"role": "assistant", "text": output}, map[string]string{"role": "user", "text": input})
	}
	slices.Reverse(history)
	return history, rows.Err()
}

func (f freshExecution) inputs(ctx context.Context, tx pgx.Tx, id RuntimeAttemptIdentity) ([]freshInput, bool, error) {
	var verified bool
	if err := tx.QueryRow(ctx, `SELECT verified_at IS NOT NULL FROM work_input_claims
		WHERE run_id=$1 AND attempt_id=$2 AND lease_id=$3 AND fencing_token=$4 AND withheld_at IS NULL FOR UPDATE`,
		id.RunID, id.AttemptID, id.LeaseID, id.FencingToken).Scan(&verified); err != nil {
		return nil, false, err
	}
	rows, err := tx.Query(ctx, `SELECT u.ordinal,u.input_ref,u.media_type,u.charged_bytes,u.digest,
			u.expires_at>clock_timestamp() AND u.checked_until>clock_timestamp() AND u.released_at IS NULL
			AND u.session_id=$2 AND u.generation=$3 AND u.purpose='session_input' AND u.policy_version=$4
			AND u.content IS NOT NULL AND u.account_id=s.owner_id AND u.epoch=s.owner_epoch
		FROM work_material_uses u JOIN work_sessions s ON s.id=u.session_id
		WHERE u.run_id=$1 AND u.kind='input' ORDER BY u.ordinal FOR SHARE OF u`,
		id.RunID, f.session, f.generation, f.policy)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var inputs []freshInput
	var total int64
	for rows.Next() {
		var entry freshInput
		var valid bool
		if err = rows.Scan(&entry.Index, &entry.Ref, &entry.Media, &entry.Size, &entry.Digest, &valid); err != nil {
			return nil, false, err
		}
		if !valid || entry.Index != len(inputs) || entry.Size <= 0 || entry.Media != "text/plain" && (entry.Index == 0 || entry.Media != "image/png") {
			return nil, false, freshStale()
		}
		if entry.Index > 0 {
			total += entry.Size
		}
		inputs = append(inputs, entry)
	}
	if err = rows.Err(); err != nil {
		return nil, false, err
	}
	if len(inputs) < 2 || len(inputs) > 4 || total > 10<<20 {
		return nil, false, freshStale()
	}
	return inputs, verified, nil
}

func attachFreshSession(ctx context.Context, tx runtimeLeaseTransaction, p RuntimeSessionPrincipal, offer *RunAssignedPayload) error {
	store, ok := tx.(*postgresRuntimeLeaseTransaction)
	if !ok {
		return nil
	}
	id := offer.AttemptIdentity.RuntimeIdentity()
	f, err := freshRunGuard(ctx, store.tx, p.EventPrincipal(), id, freshOffering)
	if err != nil || f == nil {
		return err
	}
	auth, ok := offer.Metadata["_openlinker_runtime_authority"].(map[string]any)
	scope, _ := auth["principal_scope_id"].(string)
	if !ok || scope == "" || auth["source"] != "core" || auth["execution_profile"] != runtimeExecutionProfileStandard || auth["delegation_batch"] != nil {
		return freshStale()
	}
	fresh := map[string]any{"run_id": id.RunID.String(), "attempt_id": id.AttemptID.String(), "fencing_token": id.FencingToken,
		"root_ref": f.root, "isolation_ref": f.isolation, "turn_ref": f.turn.String(), "audience_ref": f.audience, "policy_version": f.policy}
	if f.files {
		inputs, verified, err := f.inputs(ctx, store.tx, id)
		if err != nil {
			return err
		}
		if verified {
			return freshStale()
		}
		fresh["inputs"] = inputs
		offer.Input = map[string]any{}
	} else {
		message, _ := offer.Input["message"].(string)
		if len(offer.Input) != 1 || !freshPlain(message) {
			return freshStale()
		}
		history, err := f.history(ctx, store.tx, id.RunID)
		if err != nil {
			return err
		}
		if len(history) > 0 {
			fresh["history"] = history
		}
	}
	offer.Metadata = map[string]any{"_openlinker_runtime_authority": map[string]any{
		"source": "core", "principal_scope_id": scope, "execution_profile": runtimeExecutionProfileStandard, "fresh_session": fresh,
	}}
	return f.live(ctx, store.tx, p.EventPrincipal(), id, true)
}

func verifyFreshEvidence(ctx context.Context, tx pgx.Tx, p RuntimeEventPrincipal, id RuntimeAttemptIdentity, stage freshStage) error {
	f, err := freshRunGuard(ctx, tx, p, id, stage)
	if err != nil || f == nil {
		return err
	}
	if !f.started {
		return freshStale()
	}
	if f.files {
		_, verified, err := f.inputs(ctx, tx, id)
		if err != nil {
			return err
		}
		if !verified {
			return freshStale()
		}
	}
	return nil
}
