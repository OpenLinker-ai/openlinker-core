package collaboration

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
)

type deviceBinding struct {
	device, login, actor, site, endpoint, key           string
	epoch, generation, version, incarnation, credential int64
	expiry                                              time.Time
}

func (b deviceBinding) encryption(c *command) (cipher.AEAD, []byte, error) {
	key, err := deviceBytes(c.digest("device.encryption", []any{b.device, b.login, b.key}), 32)
	if err != nil {
		return nil, nil, err
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, nil, err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return nil, nil, err
	}
	aad := canonical([]any{b.device, b.login, b.actor, b.site, b.endpoint, b.key, b.epoch, b.generation, b.version,
		b.incarnation, b.credential, b.expiry.UnixMicro(), c.deployment})
	return aead, aad, nil
}

func deviceEndpointDigest(c *command, endpoint string) string {
	sum := sha256.Sum256([]byte("openlinker/work/device/endpoint\x00" + c.deployment + "\x00" + endpoint))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func (b deviceBinding) open(c *command, grant *pushAccess, data []byte) (deviceCredentials, bool) {
	aead, aad, err := b.encryption(c)
	if err != nil {
		return deviceCredentials{}, false
	}
	plain, err := aead.Open(nil, nil, data, aad)
	var sub deviceCredentials
	if err != nil || json.Unmarshal(plain, &sub) != nil || !grant.valid(sub) || deviceEndpointDigest(c, sub.Endpoint) != b.endpoint {
		return deviceCredentials{}, false
	}
	return sub, true
}

type deviceRegistration struct {
	credentials      deviceCredentials
	start, end, zone string
	until            time.Time
}

func parseDeviceRegistration(c *command, grant *pushAccess, limit time.Time) (deviceRegistration, error) {
	var reg deviceRegistration
	bad := fail(422, "invalid_subscription")
	sub := obj(c.input, "subscription")
	keys := obj(sub, "keys")
	if !exact(sub, "endpoint", "expirationTime", "keys", "permission", "quiet") || str(sub, "permission") != "granted" || !exact(keys, "p256dh", "auth") {
		return reg, bad
	}
	reg.credentials = deviceCredentials{Endpoint: str(sub, "endpoint"), P256DH: str(keys, "p256dh"), Auth: str(keys, "auth")}
	if !grant.valid(reg.credentials) {
		return reg, bad
	}
	reg.until = limit
	if sub["expirationTime"] != nil {
		expiration := num(sub, "expirationTime")
		if expiration <= 0 || expiration > maxInteger {
			return reg, bad
		}
		if deadline := time.UnixMilli(expiration); deadline.Before(reg.until) {
			reg.until = deadline
		}
	}
	if !reg.until.After(c.now) {
		return reg, bad
	}
	if sub["quiet"] != nil {
		quiet := obj(sub, "quiet")
		if !exact(quiet, "start", "end", "timezone") {
			return reg, bad
		}
		reg.start, reg.end, reg.zone = str(quiet, "start"), str(quiet, "end"), str(quiet, "timezone")
		if reg.zone == "" || reg.start == "" || reg.end == "" {
			return reg, bad
		}
		if _, err := deviceQuiet(c.now, reg.start, reg.end, reg.zone); err != nil {
			return reg, bad
		}
	}
	return reg, nil
}

func guardDeviceSubscription(c *command, result M) error {
	if result != nil {
		p := devicePrincipal(c)
		if p == nil {
			return fail(403, "unsupported_source")
		}
		var held bool
		err := c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM public.work_device_subscriptions
            WHERE device_id=$1 AND login_ref=$2 AND login_generation=$3 AND user_id=$4 AND user_epoch=$5
                AND deployment=$6 AND incarnation=$7 AND site=$8 AND token_version=$9)`,
			str(result, "device_id"), p.LoginRef, p.LoginGeneration, c.actor, c.epoch, c.deployment, c.incarnation, p.LoginSite, c.loginVersion).Scan(&held)
		if err != nil {
			return err
		}
		if !held {
			return fail(404, "unavailable")
		}
		return nil
	}
	_, err := enrollDevice(c, false)
	return err
}

func subscribeDevice(c *command) (M, error) { return enrollDevice(c, true) }

func enrollDevice(c *command, commit bool) (M, error) {
	p, grant, err := deviceEnrollment(c)
	if err != nil {
		return nil, err
	}
	consent := str(c.input, "consent_ref")
	if !validDeviceConsent(c, p, grant, consent) {
		return nil, fail(403, "invalid_consent")
	}
	reg, err := parseDeviceRegistration(c, grant, p.LoginEnd)
	if err != nil {
		return nil, err
	}
	endpoint := deviceEndpointDigest(c, reg.credentials.Endpoint)
	used := c.digest("device.consent.use", consent)
	var taken bool
	if err = c.tx.QueryRow(c.ctx, `SELECT EXISTS(SELECT FROM public.work_device_subscriptions WHERE consent_digest=$1)
        OR EXISTS(SELECT FROM public.work_device_subscriptions WHERE endpoint_digest=$2 AND state='active' AND expires_at>clock_timestamp())`, used, endpoint).Scan(&taken); err != nil {
		return nil, err
	}
	if taken {
		return nil, fail(409, "subscription_unavailable")
	}
	if !commit {
		return nil, nil
	}
	current, err := deviceAuthority(c, grant, true)
	if err != nil {
		return nil, err
	}
	if !current {
		return nil, fail(403, "invalid_consent")
	}
	if _, err = c.tx.Exec(c.ctx, `UPDATE public.work_device_subscriptions SET state='disabled',revision=revision+1,disabled_at=clock_timestamp()
        WHERE endpoint_digest=$1 AND state='active' AND expires_at<=clock_timestamp()`, endpoint); err != nil {
		return nil, err
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !validDeviceConsent(c, p, grant, consent) || !reg.until.After(c.now) {
		return nil, fail(403, "invalid_consent")
	}
	b := deviceBinding{device: id(), login: p.LoginRef, actor: c.actor, site: p.LoginSite, endpoint: endpoint, key: deviceKeyDigest(c, grant),
		epoch: c.epoch, generation: p.LoginGeneration, version: c.loginVersion, incarnation: c.incarnation, credential: grant.generation, expiry: reg.until}
	aead, aad, err := b.encryption(c)
	if err != nil {
		return nil, fail(503, "unavailable")
	}
	plain, err := json.Marshal(reg.credentials)
	if err != nil {
		return nil, fail(503, "unavailable")
	}
	encrypted := aead.Seal(nil, nil, plain, aad)
	tag, err := c.tx.Exec(c.ctx, `INSERT INTO public.work_device_subscriptions
        (device_id,login_ref,user_id,user_epoch,login_generation,token_version,deployment,incarnation,site,
         credential_generation,key_digest,consent_digest,endpoint_digest,credentials,quiet_start,quiet_end,quiet_zone,created_at,expires_at)
        VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)
        ON CONFLICT DO NOTHING`, b.device, b.login, b.actor, b.epoch, b.generation, b.version, c.deployment, b.incarnation, b.site, b.credential, b.key,
		used, b.endpoint, encrypted, reg.start, reg.end, reg.zone, c.now, b.expiry)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(409, "subscription_unavailable")
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if !validDeviceConsent(c, p, grant, consent) || !reg.until.After(c.now) {
		return nil, fail(403, "invalid_consent")
	}
	return M{"device_id": b.device, "revision": "Z1"}, nil
}

func guardDeviceDisable(c *command, result M) error {
	_, err := retireDevice(c, false, result != nil)
	return err
}

func disableDevice(c *command) (M, error) { return retireDevice(c, true, false) }

func retireDevice(c *command, commit, replay bool) (M, error) {
	device := str(c.target, "device_id")
	if !isID(device) {
		return nil, fail(404, "unavailable")
	}
	var state string
	var revision int64
	query := `SELECT state,revision FROM public.work_device_subscriptions
        WHERE device_id=$1 AND user_id=$2 AND user_epoch=$3 AND deployment=$4 AND incarnation=$5`
	if commit {
		query += " FOR UPDATE"
	}
	err := c.tx.QueryRow(c.ctx, query, device, c.actor, c.epoch, c.deployment, c.incarnation).Scan(&state, &revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, fail(404, "unavailable")
	}
	if err != nil {
		return nil, err
	}
	if replay {
		if state != "disabled" || c.condition != "Z"+strconv.FormatInt(revision-1, 10) {
			return nil, fail(409, "stale_revision")
		}
		return nil, nil
	}
	if err = c.match("Z", revision); err != nil {
		return nil, err
	}
	if state != "active" {
		return nil, fail(409, "stale_revision")
	}
	if !commit {
		return nil, nil
	}
	if err = c.resample(); err != nil {
		return nil, err
	}
	if err = c.checkNextLogin(); err != nil {
		return nil, err
	}
	tag, err := c.tx.Exec(c.ctx, `UPDATE public.work_device_subscriptions SET state='disabled',revision=revision+1,disabled_at=$3
        WHERE device_id=$1 AND revision=$2 AND state='active'`, device, revision, c.now)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, fail(409, "stale_revision")
	}
	return M{"disabled": true}, nil
}
