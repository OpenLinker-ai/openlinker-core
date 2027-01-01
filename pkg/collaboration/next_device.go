package collaboration

import (
	"crypto/hmac"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

func init() {
	nextIdentity((*command).checkNextLogin, (*command).deviceReady)
	nextRead("/devices", "", listDevices)
	nextRead("/devices/consent", "push", deviceConsent)
	nextAction("device.subscribe", subscribeDevice, guardDeviceSubscription)
	nextAction("device.disable", disableDevice, guardDeviceDisable)
	nextServe(func(h *Handler, api *echo.Group, a echo.MiddlewareFunc) {
		h.registerDeviceObservations(api.Group("/collaboration", privateResponse, h.acceptTraffic), a)
	})
	nextStart((*Handler).runDeviceDeliveries)
	nextTick(deviceSweep)
	deskSource("devices", deviceResponsibilities)
	deskNoticeQueue(queueDeviceNotice)
	deskNoticeCompleted(deviceActionCompleted)
}

func (c *command) checkNextLogin() error {
	if c.http == nil {
		return fail(401, "signed_out")
	}
	p := auth.PrincipalFrom(c.http)
	if !p.WebSession() || p.UserID.String() != c.actor || *p.JWTTokenVersion != c.loginVersion {
		return fail(401, "signed_out")
	}
	if p.LoginRef == "" {
		return nil
	}
	if err := auth.LockWebLogin(c.ctx, c.tx, p); err != nil {
		var problem *httpx.HTTPError
		if errors.As(err, &problem) && problem.Status == http.StatusUnauthorized {
			return fail(401, "signed_out")
		}
		return fail(503, "login_unavailable")
	}
	return nil
}

func deviceTables(c *command) (bool, error) {
	var installed bool
	err := c.tx.QueryRow(c.ctx, `SELECT to_regclass('public.work_device_authority') IS NOT NULL
        AND to_regclass('public.work_device_subscriptions') IS NOT NULL
        AND to_regclass('public.work_delivery_queue') IS NOT NULL
        AND to_regclass('public.login_revocations') IS NOT NULL`).Scan(&installed)
	return installed, err
}

func deviceSite(c *command) string {
	if c.http == nil || c.cfg == nil {
		return ""
	}
	r := c.http.Request()
	if values := r.Header.Values("Sec-Fetch-Site"); len(values) > 1 || len(values) == 1 && values[0] != "same-origin" {
		return ""
	}
	origins := r.Header.Values("Origin")
	if len(origins) == 1 {
		return config.WebLoginOrigin(origins[0], c.cfg.FrontendURL, c.cfg.WorkLoginAllowedOrigins)
	}
	if r.Method != "GET" || len(origins) != 0 || len(r.Header.Values("Referer")) != 1 {
		return ""
	}
	ref := strings.TrimSuffix(r.Referer(), "/")
	return config.WebLoginOrigin(ref, c.cfg.FrontendURL, c.cfg.WorkLoginAllowedOrigins)
}

func devicePrincipal(c *command) *auth.AuthPrincipal {
	if c.http == nil {
		return nil
	}
	p := auth.PrincipalFrom(c.http)
	if !p.WebSession() || p.LoginRef == "" || p.LoginGeneration <= 0 || p.UserID.String() != c.actor ||
		*p.JWTTokenVersion != c.loginVersion || !c.now.Before(p.LoginEnd) || p.LoginSite == "" || p.LoginSite != deviceSite(c) {
		return nil
	}
	return p
}

func deviceKeyDigest(c *command, grant *pushAccess) string {
	return c.digest("device.vapid", []any{grant.public, grant.generation})
}

func deviceAuthority(c *command, grant *pushAccess, advance bool) (bool, error) {
	digest := deviceKeyDigest(c, grant)
	if advance {
		_, err := c.tx.Exec(c.ctx, `INSERT INTO public.work_device_authority AS a(singleton,deployment,credential_generation,key_digest)
            VALUES(true,$1,$2,$3) ON CONFLICT(singleton) DO UPDATE
            SET credential_generation=excluded.credential_generation,key_digest=excluded.key_digest,changed_at=clock_timestamp()
            WHERE a.deployment=excluded.deployment AND a.credential_generation<excluded.credential_generation`, c.deployment, grant.generation, digest)
		if err != nil {
			return false, err
		}
	}
	var match bool
	query := `SELECT deployment=$1 AND (credential_generation<$2 OR (credential_generation=$2 AND key_digest=$3))
        FROM public.work_device_authority WHERE singleton`
	if advance {
		query += " FOR SHARE"
	}
	err := c.tx.QueryRow(c.ctx, query, c.deployment, grant.generation, digest).Scan(&match)
	if errors.Is(err, pgx.ErrNoRows) {
		return !advance, nil
	}
	return match, err
}

func (c *command) deviceReady() bool {
	if c.cfg == nil || !c.notices || c.tx == nil || c.cfg.WorkNextFeature("push") != "on" || !c.cfg.WorkNoticesEnabled {
		return false
	}
	if c.realm == "next" && c.kind == "capabilities" && devicePrincipal(c) == nil {
		return false
	}
	grant, err := newPushAccess(c.cfg)
	if err != nil {
		return false
	}
	if ok, err := deviceTables(c); err != nil || !ok {
		return false
	}
	ok, err := deviceAuthority(c, grant, false)
	return err == nil && ok
}

func deviceEnrollment(c *command) (*auth.AuthPrincipal, *pushAccess, error) {
	if c.nextMode("push") != "on" || !c.notices {
		return nil, nil, fail(403, "unavailable")
	}
	p := devicePrincipal(c)
	if p == nil {
		return nil, nil, fail(403, "unsupported_source")
	}
	grant, err := newPushAccess(c.cfg)
	if err != nil {
		return nil, nil, fail(403, "unavailable")
	}
	return p, grant, nil
}

func deviceConsentTag(c *command, p *auth.AuthPrincipal, grant *pushAccess, stamp, ref string) string {
	return c.digest("device.consent", []any{stamp, ref, c.actor, c.epoch, p.LoginRef, p.LoginGeneration, p.LoginSite, p.LoginEnd.Unix(), c.loginVersion,
		c.controlEpoch, c.modeEpoch, c.nextGenerations("push"), grant.generation, grant.public, grant.prefixes})
}

func deviceConsent(c *command) (M, error) {
	if len(c.query) > 0 {
		return nil, fail(400, "invalid_query")
	}
	p, grant, err := deviceEnrollment(c)
	if err != nil {
		return nil, err
	}
	end := c.now.Add(5 * time.Minute)
	if p.LoginEnd.Before(end) {
		end = p.LoginEnd
	}
	stamp, ref := strconv.FormatInt(end.UnixMicro(), 10), id()
	tag := deviceConsentTag(c, p, grant, stamp, ref)
	return M{"consent_ref": stamp + "." + ref + "." + tag, "expires_at": end, "vapid_public_key": grant.public,
		"credential_generation": grant.generation, "login_ref": p.LoginRef, "site": p.LoginSite, "login_end": p.LoginEnd, "server_time": c.now}, nil
}

func validDeviceConsent(c *command, p *auth.AuthPrincipal, grant *pushAccess, value string) bool {
	if len(value) > 110 {
		return false
	}
	parts := strings.Split(value, ".")
	if len(parts) != 3 || !isID(parts[1]) || len(parts[2]) != 43 {
		return false
	}
	stamp, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || stamp <= c.now.UnixMicro() || stamp > c.now.Add(5*time.Minute).UnixMicro() || stamp > p.LoginEnd.UnixMicro() {
		return false
	}
	tag := deviceConsentTag(c, p, grant, parts[0], parts[1])
	return hmac.Equal([]byte(tag), []byte(parts[2]))
}
