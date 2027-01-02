package collaboration

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type nextMetricScope struct {
	c        *command
	window   string
	from     time.Time
	entry    string
	cohort   string
	features []string
}

type nextMetricFact struct {
	kind, source, item, key, role, activity string
	generation                              int64
	at, until                               time.Time
}

func init() {
	changeCallbacks = append([]func(*command, *item, string) error{nextMetricHandling}, changeCallbacks...)
	onChange(nextMetricChanges)
	onTick(nextMetricSweep)
}

func (c *command) metricSavepoint(fn func(*command) error) {
	if c == nil || c.tx == nil || c.ctx == nil || c.now.IsZero() {
		return
	}
	var installed bool
	if err := c.tx.QueryRow(c.ctx, `SELECT to_regclass('public.work_next_metric_windows') IS NOT NULL
        AND to_regclass('public.work_next_metric_events') IS NOT NULL`).Scan(&installed); err != nil || !installed {
		return
	}
	_ = pgx.BeginFunc(c.ctx, c.tx, func(tx pgx.Tx) error {
		var previous string
		if err := tx.QueryRow(c.ctx, "SELECT current_setting('lock_timeout')").Scan(&previous); err != nil {
			return err
		}
		if _, err := tx.Exec(c.ctx, "SET LOCAL lock_timeout='50ms'"); err != nil {
			return err
		}
		task := *c
		task.tx = tx
		if err := fn(&task); err != nil {
			return err
		}
		_, err := tx.Exec(c.ctx, "SELECT set_config('lock_timeout',$1,true)", previous)
		return err
	})
}

func (c *command) observeNextMetrics(fn func(*nextMetricScope) error) {
	c.metricSavepoint(func(c *command) error {
		scope := nextMetricScope{c: c, entry: "standard", cohort: "control", features: []string{"items"}}
		var permitted bool
		var policies map[string]string
		err := c.tx.QueryRow(c.ctx, `SELECT w.id::text,w.starts_at,
            n.initialized AND COALESCE(a.enabled,n.all_users) AND EXISTS(
                SELECT 1 FROM public.work_accounts u WHERE u.user_id=$2 AND u.eligible AND u.epoch=$3),
            (SELECT jsonb_object_agg(feature,mode) FROM public.work_next_policies)
            FROM public.work_next_metric_windows w
            JOIN public.work_mode m ON m.singleton AND m.deployment=w.deployment AND m.incarnation=w.incarnation
            JOIN public.work_next_control n ON n.singleton
            LEFT JOIN public.work_next_members a ON a.user_id=$2
            WHERE m.ready AND m.verified AND m.mode<>'blocked' AND w.starts_at<=$1 AND $1<w.ends_at
            AND (NOT n.synthetic OR w.source IN ('engineering','drill'))`, c.now, nullableID(c.actor), c.epoch).
			Scan(&scope.window, &scope.from, &permitted, &policies)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if c.realm == "next" {
			scope.entry = "next"
		}
		if c.actor == "" || c.normalizing {
			scope.entry = "system"
			scope.cohort = "unknown"
		}
		if c.cfg != nil {
			permitted = permitted && (c.cfg.WorkNextPilotUsers == "*" || slices.Contains(strings.Split(c.cfg.WorkNextPilotUsers, ","), c.actor))
			switch c.cfg.AgentSharingMode {
			case "on":
				scope.features = append(scope.features, "agent_sharing")
			case "drain":
				scope.features = append(scope.features, "agent_sharing:drain")
			}
			for name, mode := range policies {
				local := c.cfg.WorkNextFeature(name)
				if mode == "disabled" || local == "disabled" {
					continue
				}
				if local == "finishing" || mode == "finishing" {
					name += ":finishing"
				}
				scope.features = append(scope.features, name)
			}
			if permitted && slices.Contains(scope.features, "desk") {
				scope.cohort = "pilot"
			}
		} else {
			scope.cohort = "unknown"
		}
		for _, name := range []string{"sources", "p1_sources", "notices", "parts", "files", "consensus", "sessions", "interactions", "flows", "plans", "rosters"} {
			switch c.feature(name) {
			case "on":
				scope.features = append(scope.features, name)
			case "finishing":
				scope.features = append(scope.features, name+":finishing")
			}
		}
		slices.Sort(scope.features)
		return fn(&scope)
	})
}

func (s *nextMetricScope) alias(purpose, key string) string {
	digest := sha256.Sum256([]byte(s.window + "/" + purpose + "/" + key))
	return hex.EncodeToString(digest[:])
}

func (s *nextMetricScope) save(f nextMetricFact) error {
	if f.key == "" || f.generation <= 0 || f.at.Before(s.from) || f.at.After(s.c.now) {
		return nil
	}
	if cap := f.at.Add(720 * time.Hour); f.until.IsZero() || cap.Before(f.until) {
		f.until = cap
	}
	if !s.c.now.Before(f.until) {
		return nil
	}
	if f.role == "" {
		f.role = "system"
	}
	if f.activity == "" {
		f.activity = "other"
	}
	var item any
	if f.item != "" {
		item = s.alias("item", f.item)
	}
	_, err := s.c.tx.Exec(s.c.ctx, `INSERT INTO public.work_next_metric_events
        (window_id,kind,source,item_alias,occurrence,generation,occurred_at,expires_at,cohort,entry,role,activity,features)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13) ON CONFLICT DO NOTHING`,
		s.window, f.kind, f.source, item, s.alias(f.source, f.key), f.generation, f.at, f.until, s.cohort, s.entry, f.role, f.activity, s.features)
	return err
}

func (c *command) nextMetric(kind, source, itemID, occurrence string, generation int64, at, until time.Time) {
	switch kind {
	case "obligation_opened", "obligation_closed", "condition_verified", "unknown_started", "unknown_resolved",
		"responsibility_changed", "handover_checked", "delivery_corrected", "device_accepted", "device_unknown":
	default:
		return
	}
	c.observeNextMetrics(func(s *nextMetricScope) error {
		return s.save(nextMetricFact{kind: kind, source: source, item: itemID, key: occurrence, generation: generation, at: at, until: until})
	})
}

func (c *command) nextMetricCommitted(result M) {
	if c.realm != "next" || c.actor == "" || c.opRef == "" || c.normalizing || c.unchanged || result == nil {
		return
	}
	var kind, source, role string
	switch c.kind {
	case "desk.read", "desk.remind":
		if result["recorded"] != true {
			return
		}
		kind, source, role = "read", "desk", "member"
		if c.kind == "desk.remind" {
			kind = "reminded"
		}
	case "tracking.acknowledge":
		kind, source, role = "action_committed", "tracking", "lead"
	case "required.consent":
		kind, source, role = "permission_requested", "required_checks", "lead"
	case "required.bind", "required.recheck":
		kind, source, role = "action_committed", "required_checks", "lead"
	case "annotation.place":
		kind, source, role = "action_committed", "annotations", "member"
	case "proposal.adopt", "proposal.decline", "proposal.withdraw":
		kind, source, role = "action_committed", "proposal_files", "member"
	default:
		return
	}
	c.observeNextMetrics(func(s *nextMetricScope) error {
		itemID := c.itemID
		if itemID == "" {
			itemID = str(c.target, "item_id")
		}
		var expiry *time.Time
		if err := s.c.tx.QueryRow(c.ctx, `SELECT (SELECT retain_until FROM public.work_next_operations
            WHERE op_ref=$1 AND user_id=$2 AND epoch=$3)`, c.opRef, c.actor, c.epoch).Scan(&expiry); err != nil {
			return err
		}
		return s.save(nextMetricFact{kind: kind, source: source, item: itemID, key: c.opRef, generation: 1, at: c.now, until: inboxTime(expiry), role: role})
	})
}

func nextMetricSweep(c *command) error {
	c.metricSavepoint(func(c *command) error {
		_, err := c.tx.Exec(c.ctx, `WITH batch AS (
            SELECT ctid FROM public.work_next_metric_events WHERE expires_at<=$1
            ORDER BY expires_at LIMIT 500 FOR UPDATE SKIP LOCKED)
            DELETE FROM public.work_next_metric_events WHERE ctid IN (SELECT ctid FROM batch)`, c.now)
		return err
	})
	return nil
}
