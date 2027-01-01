package runtime

import (
	"context"
	"errors"
	"net/http"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/labstack/echo/v4"
)

type freshStart struct {
	Identity AttemptIdentity `json:"attempt_identity"`
	Policy   int64           `json:"policy_version"`
	Digest   string          `json:"session_sha256"`
	Channel  string          `json:"channel"`
}

type freshRange struct {
	Action string    `json:"action"`
	Ref    uuid.UUID `json:"input_ref"`
	Index  int       `json:"index"`
	Offset int64     `json:"offset"`
	Length int64     `json:"length"`
	Digest string    `json:"sha256,omitempty"`
}

type freshInputRequest struct {
	Identity AttemptIdentity `json:"attempt_identity"`
	freshRange
}

type freshRangeResult struct {
	freshRange
	Data []byte `json:"data,omitempty"`
}

func (h *RuntimeHTTPController) freshExchange(start bool) echo.HandlerFunc {
	return func(c echo.Context) error {
		c.Response().Header().Set("Cache-Control", "private, no-store")
		leases, ok := h.dependencies.Leases.(*RuntimeLeaseService)
		if !ok || leases == nil || h.dependencies.Sessions == nil || h.stopping.Load() {
			return writeRuntimeError(c, runtimeUnavailableError())
		}
		repo, ok := leases.repository.(*postgresRuntimeLeaseRepository)
		if !ok || repo == nil || repo.pool == nil {
			return writeRuntimeError(c, runtimeUnavailableError())
		}
		auth, authErr := h.authenticate(c)
		if authErr != nil {
			return writeRuntimeError(c, authErr)
		}
		if !h.allowRuntimeHTTP(auth) {
			return writeRuntimeError(c, runtimeRateLimitedError())
		}
		var begin freshStart
		var input freshInputRequest
		var body any = &input
		id := &input.Identity
		if start {
			body = &begin
			id = &begin.Identity
		}
		if c.Request().URL.RawQuery != "" || !batchReadBody(c.Request(), body) || validateAttemptIdentity(*id) != nil || id.RunID.String() != c.Param("id") {
			return writeRuntimeError(c, runtimeTransportValidationError())
		}
		p, err := h.resolveSession(c, auth, id.RuntimeSessionID)
		if err != nil {
			return writeRuntimeError(c, mapRuntimeHTTPError(err))
		}
		denied := NewRuntimeTransportError(RuntimeErrorConflict, "session unavailable")
		if validatePrincipalAttemptIdentity(p, *id) != nil || leases.validateOperation(p) != nil {
			return writeRuntimeError(c, denied)
		}
		ctx, err := workauthority.Admit(c.Request().Context(), repo.pool)
		if err != nil {
			return writeRuntimeError(c, denied)
		}
		var reply any
		err = repo.WithTransaction(ctx, func(t runtimeLeaseTransaction) error {
			tx := t.(*postgresRuntimeLeaseTransaction).tx
			if err := workauthority.CheckWrite(ctx, tx); err != nil {
				return err
			}
			if _, err := leases.lockPrincipal(ctx, t, p); err != nil {
				return err
			}
			if _, _, err := lockLeaseMutation(ctx, t, p, *id); err != nil {
				return err
			}
			identity := id.RuntimeIdentity()
			f, err := freshRunGuard(ctx, tx, p.EventPrincipal(), identity, freshExecuting)
			if err != nil {
				return err
			}
			if f == nil {
				return freshStale()
			}
			if start {
				if err = f.attest(ctx, tx, begin); err != nil {
					return err
				}
				reply = map[string]bool{"accepted": true}
			} else {
				if !f.started || !f.files {
					return freshStale()
				}
				reply, err = f.exchangeInput(ctx, tx, identity, input.freshRange)
				if err != nil {
					return err
				}
			}
			if err = f.authorize(ctx, tx); err != nil {
				return err
			}
			return f.live(ctx, tx, p.EventPrincipal(), identity, false)
		})
		if err != nil {
			var lease *RuntimeLeaseError
			var session *RuntimeSessionError
			var sql *pgconn.PgError
			conflict := errors.As(err, &sql) && (sql.Code == "23514" || sql.Code == "23505" || sql.Code == "23503")
			if freshTemporary(err) || !conflict && !freshDenied(err) && !errors.As(err, &lease) && !errors.As(err, &session) {
				return writeRuntimeError(c, runtimeUnavailableError())
			}
			return writeRuntimeError(c, denied)
		}
		return c.JSON(http.StatusOK, reply)
	}
}

func (f freshExecution) attest(ctx context.Context, tx pgx.Tx, s freshStart) error {
	if s.Policy != f.policy || s.Digest == "" || s.Digest != normalizeSHA256(s.Digest) || (s.Channel != "node_readonly_v1" && s.Channel != "plugin_readonly_v1") {
		return freshStale()
	}
	if f.files {
		if _, _, err := f.inputs(ctx, tx, s.Identity.RuntimeIdentity()); err != nil {
			return err
		}
	}
	tag, err := tx.Exec(ctx, `UPDATE work_session_scopes SET session_sha256=$2,channel=$3
		WHERE session_id=$1 AND generation=$4 AND closed_at IS NULL
		AND (session_sha256 IS NULL OR session_sha256=$2 AND channel=$3)`, f.session, s.Digest, s.Channel, f.generation)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return freshStale()
	}
	if !f.started {
		tag, err = tx.Exec(ctx, `UPDATE work_session_executions SET started_at=clock_timestamp()
			WHERE run_id=$1 AND attempt_id=$2 AND revoked_at IS NULL AND started_at IS NULL`, s.Identity.RunID, s.Identity.AttemptID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return freshStale()
		}
	}
	return nil
}

func (f freshExecution) exchangeInput(ctx context.Context, tx pgx.Tx, id RuntimeAttemptIdentity, r freshRange) (*freshRangeResult, error) {
	items, verified, err := f.inputs(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	if r.Index < 0 || r.Index >= len(items) || items[r.Index].Ref != r.Ref {
		return nil, freshStale()
	}
	item := items[r.Index]
	reply := &freshRangeResult{freshRange: r}
	if r.Action == "verify" {
		if r.Index != len(items)-1 || r.Offset != item.Size || r.Length != 0 || r.Digest != "" {
			return nil, freshStale()
		}
		if !verified {
			tag, err := tx.Exec(ctx, `UPDATE work_input_claims SET verified_at=clock_timestamp()
				WHERE run_id=$1 AND attempt_id=$2 AND verified_at IS NULL AND withheld_at IS NULL
				AND NOT EXISTS(SELECT FROM work_material_uses u WHERE u.run_id=$1 AND u.kind='input' AND
					u.charged_bytes<>(SELECT coalesce(sum(x.byte_length),0) FROM work_input_ranges x
						WHERE x.input_ref=u.input_ref AND x.attempt_id=$2 AND x.acknowledged_at IS NOT NULL))`, id.RunID, id.AttemptID)
			if err != nil {
				return nil, err
			}
			if tag.RowsAffected() != 1 {
				return nil, freshStale()
			}
		}
		return reply, nil
	}
	if r.Offset < 0 || r.Offset >= item.Size || r.Offset%(1<<20) != 0 || r.Length != min(1<<20, item.Size-r.Offset) {
		return nil, freshStale()
	}
	switch r.Action {
	case "read":
		if verified || r.Digest != "" {
			return nil, freshStale()
		}
		err = tx.QueryRow(ctx, `WITH chunk AS MATERIALIZED (
			SELECT substring(content FROM $3::integer+1 FOR $4::integer) AS body FROM work_material_uses
			WHERE input_ref=$1 AND run_id=$2 AND kind='input' AND released_at IS NULL
				AND expires_at>clock_timestamp() AND checked_until>clock_timestamp()
		), record AS (
			INSERT INTO work_input_ranges(input_ref,attempt_id,lease_id,fencing_token,byte_offset,byte_length,digest)
			SELECT $1,$5,$6,$7,$3,$4,encode(sha256(body),'hex') FROM chunk
			ON CONFLICT DO NOTHING RETURNING digest
		) SELECT body,digest FROM chunk CROSS JOIN record`, r.Ref, id.RunID, r.Offset, r.Length, id.AttemptID, id.LeaseID, id.FencingToken).Scan(&reply.Data, &reply.Digest)
		if err != nil {
			return nil, err
		}
		if int64(len(reply.Data)) != r.Length {
			return nil, freshStale()
		}
	case "ack":
		if r.Digest == "" || normalizeSHA256(r.Digest) != r.Digest {
			return nil, freshStale()
		}
		var done bool
		err = tx.QueryRow(ctx, `SELECT acknowledged_at IS NOT NULL FROM work_input_ranges
			WHERE input_ref=$1 AND byte_offset=$2 AND byte_length=$3 AND digest=$4 AND attempt_id=$5 FOR UPDATE`,
			r.Ref, r.Offset, r.Length, r.Digest, id.AttemptID).Scan(&done)
		if err != nil {
			return nil, err
		}
		if !done {
			tag, err := tx.Exec(ctx, `UPDATE work_input_ranges SET acknowledged_at=clock_timestamp()
				WHERE input_ref=$1 AND byte_offset=$2 AND acknowledged_at IS NULL`, r.Ref, r.Offset)
			if err != nil {
				return nil, err
			}
			if tag.RowsAffected() != 1 {
				return nil, freshStale()
			}
		}
	default:
		return nil, freshStale()
	}
	return reply, nil
}
