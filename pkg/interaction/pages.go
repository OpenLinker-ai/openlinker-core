package interaction

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v4"
)

type pageRequest struct {
	limit  int
	cursor string
}

func parsePage(query string) (pageRequest, error) {
	p := pageRequest{limit: 20}
	values, err := url.ParseQuery(query)
	if err != nil {
		return p, ErrInvalid
	}
	for key, value := range values {
		if len(value) != 1 || value[0] == "" {
			return p, ErrInvalid
		}
		switch key {
		case "limit":
			n, err := strconv.Atoi(value[0])
			if err != nil || n < 1 || n > maxPage || strconv.Itoa(n) != value[0] {
				return p, ErrInvalid
			}
			p.limit = n
		case "cursor":
			if len(value[0]) > 512 {
				return p, ErrInvalid
			}
			p.cursor = value[0]
		default:
			return p, ErrInvalid
		}
	}
	return p, nil
}

type pageCursor struct {
	At      int64     `json:"at"`
	ID      uuid.UUID `json:"id"`
	Expires int64     `json:"expires"`
}

type pageScope struct {
	seal   cipher.AEAD
	scope  []byte
	now    time.Time
	expiry time.Time
}

func (q source) pageScope(c echo.Context, route string, limit int, generation, actorGeneration int64) (pageScope, error) {
	if q.s.secret == "" {
		return pageScope{}, ErrStale
	}
	key := sha256.Sum256([]byte("openlinker/interaction/page/v1\x00" + q.s.secret))
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return pageScope{}, err
	}
	seal, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return pageScope{}, err
	}
	p := auth.PrincipalFrom(c)
	login := p.LoginRef
	if login == "" {
		digest := sha256.Sum256([]byte(c.Request().Header.Get("Authorization")))
		login = base64.RawURLEncoding.EncodeToString(digest[:])
	}
	scope, err := json.Marshal([]any{q.gate.deployment, q.gate.epoch, generation, q.actor, actorGeneration,
		*p.JWTTokenVersion, p.LoginSite, login, p.LoginGeneration, route, limit})
	expiry := q.now.Add(5 * time.Minute)
	if !p.LoginEnd.IsZero() && p.LoginEnd.Before(expiry) {
		expiry = p.LoginEnd
	}
	return pageScope{seal: seal, scope: scope, now: q.now, expiry: expiry}, err
}

func (s pageScope) encode(key *PendingKey) (*string, error) {
	if key == nil {
		return nil, nil
	}
	raw, err := json.Marshal(pageCursor{At: key.Deadline.UnixMicro(), ID: key.ID, Expires: s.expiry.UnixMicro()})
	if err != nil {
		return nil, err
	}
	cursor := base64.RawURLEncoding.EncodeToString(s.seal.Seal(nil, nil, raw, s.scope))
	return &cursor, nil
}

func (s pageScope) decode(input string) (*PendingKey, error) {
	if input == "" {
		return nil, nil
	}
	raw, err := base64.RawURLEncoding.Strict().DecodeString(input)
	if err != nil || base64.RawURLEncoding.EncodeToString(raw) != input {
		return nil, ErrInvalid
	}
	data, err := s.seal.Open(nil, nil, raw, s.scope)
	var p pageCursor
	if err != nil || json.Unmarshal(data, &p) != nil || p.ID == uuid.Nil || p.Expires <= s.now.UnixMicro() || p.Expires > s.expiry.UnixMicro() {
		return nil, ErrInvalid
	}
	return &PendingKey{Deadline: time.UnixMicro(p.At).UTC(), ID: p.ID}, nil
}

func visiblePage[T any](ctx context.Context, scope pageScope, req pageRequest, get func(context.Context, *PendingKey, int) ([]T, *PendingKey, error)) (any, error) {
	after, err := scope.decode(req.cursor)
	if err != nil {
		return nil, err
	}
	items := make([]T, 0, req.limit)
	for inspected := 0; inspected < 8*maxPage; {
		limit := req.limit - len(items)
		rows, next, err := get(ctx, after, limit)
		if err != nil {
			return nil, err
		}
		items = append(items, rows...)
		after = next
		if after == nil || len(items) == req.limit {
			break
		}
		inspected += limit
	}
	next, err := scope.encode(after)
	return map[string]any{"items": items, "next": next}, err
}

func (q source) summaries(ctx context.Context, after *PendingKey, limit int) ([]summary, *PendingKey, error) {
	refs, next, err := q.pending(ctx, after, limit, nil)
	rows := make([]summary, 0, len(refs))
	for _, r := range refs {
		rows = append(rows, summary{ID: r.ID, Kind: r.Kind, Status: r.Status, Deadline: r.Deadline})
	}
	return rows, next, err
}

func (s *Service) pendingPage(c echo.Context) error {
	return s.view(c, "pending")
}

func (s *Service) receiptPage(c echo.Context) error {
	return s.view(c, "receipts")
}

func (s *Service) singleReceipt(c echo.Context) error {
	return s.view(c, "receipt")
}

func (s *Service) view(c echo.Context, route string) error {
	query := c.Request().URL.RawQuery
	req, err := parsePage(query)
	if err != nil || route == "receipt" && query != "" {
		return respond(c, nil, ErrInvalid)
	}
	if s == nil || s.pool == nil {
		return httpx.ServiceUnavailable("interaction service unavailable")
	}
	ctx := c.Request().Context()
	p := auth.PrincipalFrom(c)
	var result any
	err = pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		gate, err := s.databaseMode(ctx, tx)
		if err != nil {
			return err
		}
		if err := lockPrincipal(ctx, tx, p); err != nil {
			return err
		}
		q := source{s: s, tx: tx, actor: p.UserID, gate: gate}
		var generation, actorGeneration int64
		err = tx.QueryRow(ctx, `SELECT c.generation,COALESCE(p.generation,1),clock_timestamp()
FROM interaction_receipt_control c LEFT JOIN work_plan_principals p ON p.user_id=$1
WHERE c.singleton AND c.deployment=$2 AND NOT c.drain_pending`, p.UserID, gate.deployment).Scan(&generation, &actorGeneration, &q.now)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrStale
		}
		if err != nil {
			return err
		}
		q.now = q.now.UTC()
		if route == "receipt" {
			id, _ := uuid.Parse(c.Param("id"))
			result, err = q.lookup(ctx, id)
			return err
		}
		scope, err := q.pageScope(c, route, req.limit, generation, actorGeneration)
		if err != nil {
			return err
		}
		if route == "pending" {
			result, err = visiblePage(ctx, scope, req, q.summaries)
		} else {
			result, err = visiblePage(ctx, scope, req, q.receipts)
		}
		return err
	})
	var failure *httpx.HTTPError
	switch {
	case errors.Is(err, errMissingReceipt):
		return httpx.NewError(http.StatusGone, "INTERACTION_RECEIPT_UNAVAILABLE", "original decision evidence unavailable")
	case err == nil, errors.Is(err, ErrInvalid), errors.Is(err, pgx.ErrNoRows), errors.As(err, &failure):
		return respond(c, result, err)
	default:
		return httpx.ServiceUnavailable("interaction service unavailable")
	}
}
