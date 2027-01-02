package collaboration

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

func (a *governanceSession) planSource(action string, input M) (M, error) {
	if str(input, "deployment") != a.deployment {
		return nil, fail(403, "deployment_mismatch")
	}
	if num(input, "mode_epoch") != a.modeEpoch || num(input, "incarnation") != a.incarnation {
		return nil, fail(409, "old_generation")
	}
	if action != "plan-revoke" && (a.cfg.ValidateCollaboration() != nil || a.cfg.WorkItemsMode != "on" || a.cfg.WorkExtension("plans") != "on" ||
		a.mode != "on" || a.feature("plans") != "on") {
		return nil, fail(403, "unavailable")
	}
	var result M
	var err error
	switch action {
	case "plan-register":
		result, err = a.registerPlanSource(input)
	case "plan-revoke":
		result, err = a.revokePlanSource(input)
	case "plan-deliver":
		result, err = a.deliverPlanEvent(input)
	default:
		return nil, fail(400, "invalid_input")
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fail(404, "unavailable")
	}
	return result, err
}

func planSourceTime(value string) (time.Time, bool) {
	t, err := time.Parse(time.RFC3339Nano, value)
	return t, err == nil && datePattern.MatchString(value) && strings.HasSuffix(value, "Z") && t.Year() > 0
}

func (a *governanceSession) registerPlanSource(input M) (M, error) {
	user, ref, registration := str(input, "user_id"), str(input, "account_ref"), str(input, "registration_id")
	object, label := str(input, "object_ref"), str(input, "label")
	pub, decoded := governanceBytes(str(input, "ed25519"), ed25519.PublicKeySize)
	expires, valid := planSourceTime(str(input, "expires_at"))
	if !exact(input, "deployment", "mode_epoch", "incarnation", "registration_id", "user_id", "account_ref", "object_ref", "label", "ed25519", "expires_at") ||
		!isID(user) || !isID(ref) || !isID(registration) || !validText(object, 128) || !validText(label, 120) ||
		!decoded || len(pub) != ed25519.PublicKeySize || bytes.Equal(pub, make([]byte, ed25519.PublicKeySize)) || !valid {
		return nil, fail(400, "invalid_input")
	}
	for _, key := range a.store.keys {
		if bytes.Equal(pub, key.key) {
			return nil, fail(400, "invalid_input")
		}
	}
	var epoch int64
	if err := a.tx.QueryRow(a.ctx, `SELECT epoch FROM public.work_accounts WHERE user_id=$1 AND applicant_ref=$2
      AND eligible AND pilot AND NOT erased AND invalidated_at IS NULL FOR SHARE`, user, ref).Scan(&epoch); err != nil {
		return nil, err
	}
	if _, err := planCheckAccount(a.command, user, epoch, false); err != nil {
		return nil, err
	}
	if err := a.resample(); err != nil {
		return nil, err
	}
	if !expires.After(a.now) || expires.After(a.now.Add(30*day)) {
		return nil, fail(400, "invalid_input")
	}
	identity := canonical([]any{"openlinker/plan-connection/v1", a.incarnation, registration})
	connection := uuid.NewHash(sha256.New(), uuid.MustParse(a.deployment), identity, 8).String()
	tag, err := a.tx.Exec(a.ctx, `INSERT INTO public.work_plan_connections(id,owner_id,owner_epoch,public_key,created_at,expires_at)
        VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT(id) DO NOTHING`, connection, user, epoch, pub, a.now, expires)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 1 {
		_, err = a.tx.Exec(a.ctx, `INSERT INTO public.work_plan_objects(connection_id,object_ref,label,approved_at)
            VALUES($1,$2,$3,$4)`, connection, object, label, a.now)
	} else {
		var same bool
		err = a.tx.QueryRow(a.ctx, `SELECT EXISTS(
            SELECT 1 FROM public.work_plan_connections s JOIN public.work_plan_objects o ON o.connection_id=s.id
            WHERE s.id=$1 AND s.owner_id=$2 AND s.owner_epoch=$3 AND s.public_key=$4 AND s.expires_at=$5
            AND o.object_ref=$6 AND o.label=$7 AND s.revoked_at IS NULL AND o.revoked_at IS NULL
            AND s.expires_at>clock_timestamp() FOR SHARE OF s,o)`, connection, user, epoch, pub, expires, object, label).Scan(&same)
		if err == nil && !same {
			return nil, fail(409, "connection_conflict")
		}
	}
	return M{"connection_id": connection}, err
}

func (a *governanceSession) deliverPlanEvent(input M) (M, error) {
	m := obj(input, "event")
	sig, decoded := governanceBytes(str(input, "signature"), ed25519.SignatureSize)
	regression, ok := m["regression"].(bool)
	if !exact(input, "deployment", "mode_epoch", "incarnation", "event", "signature") ||
		!exact(m, "connection_id", "delivery_id", "object_ref", "occurred_at", "source_version", "content_digest", "regression") ||
		!decoded || !ok {
		return nil, fail(400, "invalid_input")
	}
	delivery := PlanDelivery{ConnectionID: str(m, "connection_id"), DeliveryID: str(m, "delivery_id"), ObjectRef: str(m, "object_ref"),
		ContentDigest: str(m, "content_digest"), Regression: regression}
	if m["occurred_at"] != nil {
		at, valid := planSourceTime(str(m, "occurred_at"))
		if !valid {
			return nil, fail(400, "invalid_input")
		}
		delivery.OccurredAt = &at
	}
	if m["source_version"] != nil {
		version := num(m, "source_version")
		delivery.SourceVersion = &version
	}
	receipt, err := receivePlanDelivery(a.ctx, a.pool, a.tx, delivery, sig)
	if err != nil {
		return nil, err
	}
	return M{"receipt": receipt}, nil
}

func (a *governanceSession) revokePlanSource(input M) (M, error) {
	user, connection, object := str(input, "user_id"), str(input, "connection_id"), str(input, "object_ref")
	if !exact(input, "deployment", "mode_epoch", "incarnation", "user_id", "connection_id", "object_ref") ||
		!isID(user) || !isID(connection) || !validText(object, 128) {
		return nil, fail(400, "invalid_input")
	}
	var found bool
	if err := a.tx.QueryRow(a.ctx, `SELECT true FROM public.work_plan_connections s JOIN public.work_plan_objects o ON o.connection_id=s.id
        WHERE s.id=$1 AND s.owner_id=$2 AND o.object_ref=$3 FOR UPDATE OF s,o`, connection, user, object).Scan(&found); err != nil {
		return nil, err
	}
	return M{"status": "revoked"}, a.closePlanSources(connection, object)
}

func (a *governanceSession) closePlanSources(connection, object string) error {
	if err := a.resample(); err != nil {
		return err
	}
	for _, q := range []string{
		`UPDATE public.work_plan_objects SET revoked_at=$1 WHERE revoked_at IS NULL
            AND ($2::uuid IS NULL OR (connection_id=$2 AND object_ref=$3))`,
		`UPDATE public.work_plan_connections s SET revoked_at=$1 WHERE revoked_at IS NULL
            AND ($2::uuid IS NULL OR (id=$2 AND NOT EXISTS(SELECT 1 FROM public.work_plan_objects o
              WHERE o.connection_id=s.id AND o.object_ref<>$3 AND o.revoked_at IS NULL)))`,
		`WITH ended AS (
            UPDATE public.work_plan_bindings SET ended_at=$1,high_version=NULL,high_digest=NULL WHERE ended_at IS NULL
              AND ($2::uuid IS NULL OR (connection_id=$2 AND object_ref=$3)) RETURNING plan_id)
          UPDATE public.work_plans SET revision=revision+1,updated_at=$1 WHERE id IN (SELECT plan_id FROM ended)`,
		`UPDATE public.work_plan_jobs j SET status='ignored',processed_at=$1,reason='unbound' FROM public.work_plan_bindings b
            WHERE j.binding_id=b.id AND j.processed_at IS NULL AND ($2::uuid IS NULL OR (b.connection_id=$2 AND b.object_ref=$3))`,
	} {
		if _, err := a.tx.Exec(a.ctx, q, a.now, planOptional(connection), object); err != nil {
			return err
		}
	}
	return nil
}
