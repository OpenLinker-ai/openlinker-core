package auth

import (
	"context"
	"errors"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/OpenLinker-ai/openlinker-core/pkg/workauthority"
)

type loginAuthority struct {
	user, site, deployment               string
	epoch, version, incarnation, control int64
}

func loginRelations(ctx context.Context, tx pgx.Tx) (bool, error) {
	var present bool
	err := tx.QueryRow(ctx, `SELECT to_regclass('public.web_login_instances') IS NOT NULL`).Scan(&present)
	if err != nil {
		return false, httpx.ServiceUnavailable("")
	}
	return present, nil
}

func loginWrite(ctx context.Context, tx pgx.Tx) error {
	if workauthority.CheckWrite(ctx, tx) != nil {
		return httpx.ServiceUnavailable("")
	}
	return nil
}

func (s *Service) loginAuthority(ctx context.Context, tx pgx.Tx, resp *AuthResponse) (*loginAuthority, error) {
	site, _ := ctx.Value(loginContextKey{}).(string)
	if site == "" {
		return nil, nil
	}
	if err := loginWrite(ctx, tx); err != nil {
		return nil, err
	}
	var a loginAuthority
	a.site, a.user = site, resp.UserID
	var open bool
	err := tx.QueryRow(ctx, `SELECT m.deployment::text,m.incarnation,m.control_epoch,
        m.ready AND m.verified AND m.mode='on' AND p.mode='on' AND c.initialized AND
        COALESCE((SELECT enabled FROM public.work_next_members WHERE user_id=$1),c.all_users)
        FROM public.work_mode m JOIN public.work_next_control c ON c.singleton
        JOIN public.work_next_policies p ON p.feature='desk'
        WHERE m.singleton FOR SHARE OF m,c,p`, a.user).Scan(&a.deployment, &a.incarnation, &a.control, &open)
	if err != nil {
		return nil, httpx.ServiceUnavailable("")
	}
	if !open {
		return nil, nil
	}
	claims, err := ParseTokenClaims(resp.JWT, s.jwtSecret)
	if err != nil || claims.Subject != a.user || claims.LoginRef != "" {
		return nil, httpx.Unauthorized("")
	}
	var eligible bool
	err = tx.QueryRow(ctx, `SELECT u.token_version,a.epoch,a.eligible AND a.pilot AND NOT a.erased
        FROM public.users u JOIN public.work_accounts a ON a.user_id=u.id
        WHERE u.id=$1 AND u.token_version=$2 AND u.disabled_at IS NULL AND u.deleted_at IS NULL FOR SHARE OF u,a`, a.user, claims.TokenVersion).Scan(&a.version, &a.epoch, &eligible)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, httpx.Unauthorized("")
	}
	if err != nil {
		return nil, httpx.ServiceUnavailable("")
	}
	if !eligible {
		return nil, nil
	}
	return &a, nil
}

func (s *Service) BindWebHandoff(ctx context.Context, tx pgx.Tx, codeHash string, resp *AuthResponse) error {
	if site, _ := ctx.Value(loginContextKey{}).(string); site == "" {
		return nil
	}
	if ok, err := loginRelations(ctx, tx); err != nil || !ok {
		return err
	}
	a, err := s.loginAuthority(ctx, tx, resp)
	if err != nil || a == nil {
		return err
	}
	tag, err := tx.Exec(ctx, `INSERT INTO public.web_login_handoffs
        (code_hash,user_id,user_epoch,token_version,deployment,incarnation,control_epoch,site,expires_at)
        SELECT code_hash,user_id,$3,$4,$5,$6,$7,$8,expires_at FROM public.oauth_login_codes
        WHERE code_hash=$1 AND user_id=$2 AND consumed_at IS NULL AND expires_at>clock_timestamp()`,
		codeHash, a.user, a.epoch, a.version, a.deployment, a.incarnation, a.control, a.site)
	if err != nil || tag.RowsAffected() != 1 {
		return httpx.ServiceUnavailable("")
	}
	return nil
}

func (s *Service) CompleteWebLogin(ctx context.Context, tx pgx.Tx, resp *AuthResponse, codeHash string) error {
	if ok, err := loginRelations(ctx, tx); err != nil || !ok {
		return err
	}
	var bound loginAuthority
	if codeHash != "" {
		var end time.Time
		err := tx.QueryRow(ctx, `SELECT user_id::text,user_epoch,token_version,deployment::text,incarnation,control_epoch,site,expires_at
            FROM public.web_login_handoffs WHERE code_hash=$1 FOR UPDATE`, codeHash).
			Scan(&bound.user, &bound.epoch, &bound.version, &bound.deployment, &bound.incarnation, &bound.control, &bound.site, &end)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return httpx.ServiceUnavailable("")
		}
	}
	a, err := s.loginAuthority(ctx, tx, resp)
	if err != nil {
		return err
	}
	if codeHash != "" {
		if a == nil || *a != bound {
			return httpx.Unauthorized("")
		}
		tag, err := tx.Exec(ctx, "DELETE FROM public.web_login_handoffs WHERE code_hash=$1 AND expires_at>clock_timestamp()", codeHash)
		if err != nil {
			return httpx.ServiceUnavailable("")
		}
		if tag.RowsAffected() != 1 {
			return httpx.Unauthorized("")
		}
	}
	if a == nil {
		return nil
	}
	var issued, end time.Time
	var generation int64
	var ref string
	err = tx.QueryRow(ctx, `WITH sample AS (SELECT date_trunc('second',clock_timestamp()) AS ts)
        INSERT INTO public.web_login_instances(user_id,user_epoch,token_version,deployment,incarnation,site,issued_at,absolute_end)
        SELECT $1,$2,$3,$4,$5,$6,ts,ts+interval '24 hours' FROM sample
        RETURNING login_ref::text,generation,issued_at,absolute_end`, a.user, a.epoch, a.version, a.deployment, a.incarnation, a.site).Scan(&ref, &generation, &issued, &end)
	if err != nil {
		return httpx.ServiceUnavailable("")
	}
	return s.signLogin(resp, ref, a.site, a.version, generation, issued, end)
}

func (s *Service) signLogin(resp *AuthResponse, ref, site string, version, generation int64, issued, end time.Time) error {
	exp := issued.Add(s.jwtExpire)
	if exp.After(end) {
		exp = end
	}
	if !exp.After(issued) || exp.Unix() <= issued.Unix() {
		return httpx.Unauthorized("")
	}
	claims := Claims{
		RegisteredClaims: jwt.RegisteredClaims{Issuer: jwtIssuer, Subject: resp.UserID, ID: uuid.NewString(), IssuedAt: jwt.NewNumericDate(issued), ExpiresAt: jwt.NewNumericDate(exp)},
		TokenVersion:     version, LoginRef: ref, LoginGeneration: generation, LoginSite: site, LoginEnd: end.Unix(),
	}
	token, err := signClaims(claims, s.jwtSecret)
	if err != nil {
		return httpx.Internal("")
	}
	resp.JWT = token
	return nil
}

func (s *Service) respondWithLogin(ctx context.Context, user *db.User) (*AuthResponse, error) {
	resp, err := s.respondWithToken(user)
	if site, _ := ctx.Value(loginContextKey{}).(string); err != nil || site == "" {
		return resp, err
	}
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error { return s.CompleteWebLogin(ctx, tx, resp, "") })
	if err != nil {
		return nil, loginError(err)
	}
	return resp, nil
}

func loginError(err error) error {
	var known *httpx.HTTPError
	if errors.As(err, &known) {
		return known
	}
	return httpx.ServiceUnavailable("")
}

func (s *Service) refreshWebLogin(ctx context.Context, p *AuthPrincipal) (*AuthResponse, error) {
	var resp *AuthResponse
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if p.LoginRef != "" {
			if err := loginWrite(ctx, tx); err != nil {
				return err
			}
		}
		var one int
		err := tx.QueryRow(ctx, `SELECT 1 FROM public.users WHERE id=$1 AND token_version=$2
            AND disabled_at IS NULL AND deleted_at IS NULL FOR SHARE`, p.UserID, *p.JWTTokenVersion).Scan(&one)
		if errors.Is(err, pgx.ErrNoRows) {
			return httpx.Unauthorized("")
		}
		if err != nil {
			return err
		}
		if p.LoginRef != "" {
			if err := lockLogin(ctx, tx, p, " FOR UPDATE"); err != nil {
				return err
			}
		}
		resp, err = s.GetAuthResponseWithTx(ctx, tx, p.UserID)
		if err != nil || p.LoginRef == "" {
			return err
		}
		var issued time.Time
		if err = tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&issued); err != nil {
			return err
		}
		return s.signLogin(resp, p.LoginRef, p.LoginSite, *p.JWTTokenVersion, p.LoginGeneration, issued, p.LoginEnd)
	})
	if err != nil {
		return nil, loginError(err)
	}
	return resp, nil
}
