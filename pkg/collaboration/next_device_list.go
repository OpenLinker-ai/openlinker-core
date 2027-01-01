package collaboration

import (
	"crypto/hmac"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
)

func deviceCursor(c *command, head string) string {
	return head + "." + c.digest("device.cursor", []any{c.nextLogin(), c.actor, c.epoch, c.incarnation, c.controlEpoch, head})
}

func parseDevicePage(c *command) (int, time.Time, string, error) {
	limit := 20
	bad := fail(400, "invalid_query")
	for key := range c.query {
		if key != "limit" && key != "cursor" {
			return 0, time.Time{}, "", bad
		}
	}
	if c.query.Has("limit") {
		value := c.query.Get("limit")
		size, err := strconv.Atoi(value)
		if err != nil || size < 1 || size > 100 || strconv.Itoa(size) != value {
			return 0, time.Time{}, "", bad
		}
		limit = size
	}
	if !c.query.Has("cursor") {
		return limit, time.Time{}, "", nil
	}
	value := c.query.Get("cursor")
	parts := strings.Split(value, ".")
	if len(parts) != 4 || !isID(parts[1]) || len(parts[3]) != 43 || !hmac.Equal([]byte(value), []byte(deviceCursor(c, strings.Join(parts[:3], ".")))) {
		return 0, time.Time{}, "", bad
	}
	stamp, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || stamp <= 0 || stamp > c.now.UnixMicro() {
		return 0, time.Time{}, "", bad
	}
	until, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || until <= c.now.UnixMicro() {
		return 0, time.Time{}, "", bad
	}
	return limit, time.UnixMicro(stamp), parts[1], nil
}

func listDevices(c *command) (M, error) {
	limit, stamp, after, err := parseDevicePage(c)
	if err != nil {
		return nil, err
	}
	if ok, err := deviceTables(c); err != nil || !ok {
		return nil, fail(503, "unavailable")
	}
	p := auth.PrincipalFrom(c.http)
	if !p.WebSession() || c.nextLogin() == "" {
		return nil, fail(403, "unsupported_source")
	}
	grant, _ := newPushAccess(c.cfg)
	var localKey string
	if grant != nil {
		localKey = deviceKeyDigest(c, grant)
	}
	rows, err := c.tx.Query(c.ctx, `SELECT d.device_id::text,d.login_ref::text,d.state,d.revision,d.created_at,d.expires_at,
        d.credential_generation,d.key_digest,COALESCE(a.credential_generation=d.credential_generation AND a.key_digest=d.key_digest,false)
        FROM public.work_device_subscriptions d LEFT JOIN public.work_device_authority a ON a.singleton AND a.deployment=d.deployment
        WHERE d.user_id=$1 AND d.user_epoch=$2 AND d.deployment=$3 AND d.incarnation=$4 AND d.created_at<=$5 AND
            ($6::text='' OR (d.created_at,d.device_id)<($7, NULLIF($6,'')::uuid))
        ORDER BY d.created_at DESC,d.device_id DESC LIMIT $8`, c.actor, c.epoch, c.deployment, c.incarnation, c.now, after, stamp, limit+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]M, 0, limit)
	var next any
	var last string
	for rows.Next() {
		if len(items) == limit {
			end := c.now.Add(5 * time.Minute)
			if !p.LoginEnd.IsZero() && p.LoginEnd.Before(end) {
				end = p.LoginEnd
			}
			next = deviceCursor(c, last+"."+strconv.FormatInt(end.UnixMicro(), 10))
			break
		}
		var device, login, state, key string
		var revision, generation int64
		var created, end time.Time
		var currentKey bool
		if err = rows.Scan(&device, &login, &state, &revision, &created, &end, &generation, &key, &currentKey); err != nil {
			return nil, err
		}
		if state == "active" {
			if !end.After(c.now) {
				state = "expired"
			} else if !currentKey || grant != nil && (generation != grant.generation || key != localKey) {
				state = "rotated"
			}
		}
		items = append(items, M{"device_id": device, "short_id": device[:8], "current": login == p.LoginRef, "state": state,
			"revision": "Z" + strconv.FormatInt(revision, 10), "expires_at": end.UTC()})
		last = strconv.FormatInt(created.UnixMicro(), 10) + "." + device
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return M{"items": items, "next": next}, nil
}

func deviceResponsibilities(c *command, q deskQuery) ([]deskAction, string, error) {
	if q.Purpose != "handover" && q.Purpose != "closeout" {
		return nil, "", nil
	}
	if ok, err := deviceTables(c); err != nil || !ok {
		return nil, "", fail(503, "source_unavailable")
	}
	limit := min(100, max(1, q.Limit))
	args := pgx.NamedArgs{"actor": c.actor, "epoch": c.epoch, "deployment": c.deployment, "incarnation": c.incarnation, "now": c.now}
	query := `SELECT device_id::text,revision,login_generation,credential_generation,created_at,expires_at
        FROM public.work_device_subscriptions
        WHERE user_id=@actor AND user_epoch=@epoch AND deployment=@deployment AND incarnation=@incarnation
        AND state='active' AND expires_at>@now`
	if len(q.Keys) > 0 {
		for _, key := range q.Keys {
			if !isID(key) {
				return nil, "", fail(404, "unavailable")
			}
		}
		query += " AND device_id=ANY(@keys::uuid[]) ORDER BY device_id"
		args["keys"] = q.Keys
	} else {
		if q.After != "" {
			if !isID(q.After) {
				return nil, "", fail(400, "invalid_query")
			}
			query += " AND device_id>@after"
			args["after"] = q.After
		}
		query += " ORDER BY device_id LIMIT @limit"
		args["limit"] = limit + 1
	}
	rows, err := c.tx.Query(c.ctx, query, args)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	out := make([]deskAction, 0, limit)
	var next string
	for rows.Next() {
		if len(q.Keys) == 0 && len(out) == limit {
			next = out[len(out)-1].Key
			break
		}
		var device string
		var revision, login, generation int64
		var since, end time.Time
		if err = rows.Scan(&device, &revision, &login, &generation, &since, &end); err != nil {
			return nil, "", err
		}
		condition := "Z" + strconv.FormatInt(revision, 10)
		a := deskAction{Key: device, Occurrence: device + "." + strconv.FormatInt(login, 10) + "." + strconv.FormatInt(generation, 10),
			Version: condition, Kind: "device_disable", Role: "owner", Lane: "mine", Route: "devices", Object: device,
			Since: since.UTC(), Hard: end.UTC(), NextCheck: end.UTC(), Reason: "active_subscription", Disposition: "original",
			Target: M{"device_id": device}, Condition: condition, Allowed: []string{"device.disable"}}
		out = append(out, a)
	}
	return out, next, rows.Err()
}
