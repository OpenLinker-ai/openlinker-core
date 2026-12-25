package notification

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog/log"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

const (
	KindAgentRunWaiting = "agent_run_waiting"

	ResourceTypeAgent = "agent"

	MergeWindow = 30 * time.Minute

	DefaultPageSize = 20
	MaxPageSize     = 100
)

type Occurrence struct {
	UserID       uuid.UUID
	Kind         string
	ResourceType string
	ResourceID   uuid.UUID
	MergeKey     string
	Payload      map[string]any
}

func AgentRunWaiting(ownerID, agentID uuid.UUID, waitingReason string) Occurrence {
	return Occurrence{
		UserID:       ownerID,
		Kind:         KindAgentRunWaiting,
		ResourceType: ResourceTypeAgent,
		ResourceID:   agentID,
		MergeKey:     "agent:" + agentID.String() + ":" + waitingReason,
		Payload:      map[string]any{"waiting_reason": waitingReason},
	}
}

func Record(ctx context.Context, queries *db.Queries, occurrence Occurrence) error {
	if occurrence.UserID == uuid.Nil || occurrence.ResourceID == uuid.Nil ||
		occurrence.Kind == "" || occurrence.ResourceType == "" || occurrence.MergeKey == "" {
		return errors.New("notification occurrence is incomplete")
	}
	payload := occurrence.Payload
	if payload == nil {
		payload = map[string]any{}
	}
	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if err := queries.LockNotificationMergeKey(ctx, db.NotificationMergeKeyParams{
		UserID: occurrence.UserID, Kind: occurrence.Kind, MergeKey: occurrence.MergeKey,
	}); err != nil {
		return err
	}
	_, err = queries.MergeNotificationOccurrence(ctx, db.MergeNotificationOccurrenceParams{
		UserID: occurrence.UserID, Kind: occurrence.Kind, MergeKey: occurrence.MergeKey,
		WindowSeconds: int64(MergeWindow / time.Second),
	})
	if err == nil {
		return nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	_, err = queries.InsertNotification(ctx, db.InsertNotificationParams{
		UserID: occurrence.UserID, Kind: occurrence.Kind, ResourceType: occurrence.ResourceType,
		ResourceID: occurrence.ResourceID, MergeKey: occurrence.MergeKey, Payload: encoded,
	})
	return err
}

type Resource struct {
	Type string `json:"type"`
	ID   string `json:"id"`
	Slug string `json:"slug,omitempty"`
	Name string `json:"name,omitempty"`
}

type Response struct {
	ID              string         `json:"id"`
	Kind            string         `json:"kind"`
	Resource        Resource       `json:"resource"`
	Payload         map[string]any `json:"payload"`
	OccurrenceCount int32          `json:"occurrence_count"`
	LastOccurredAt  string         `json:"last_occurred_at"`
	ReadAt          *string        `json:"read_at,omitempty"`
	SourceAlertID   *string        `json:"source_alert_id,omitempty"`
	CreatedAt       string         `json:"created_at"`
}

type ListResponse struct {
	Items      []Response `json:"items"`
	Unread     int32      `json:"unread"`
	NextCursor string     `json:"next_cursor,omitempty"`
}

type Service struct {
	pool    *pgxpool.Pool
	queries *db.Queries
}

func NewService(pool *pgxpool.Pool) *Service {
	return &Service{pool: pool, queries: db.New(pool)}
}

func (s *Service) List(ctx context.Context, userID uuid.UUID, limit int32, cursor string) (*ListResponse, error) {
	if limit <= 0 {
		limit = DefaultPageSize
	}
	if limit > MaxPageSize {
		limit = MaxPageSize
	}
	params := db.ListNotificationsByUserParams{UserID: userID, PageLimit: limit + 1}
	if cursor != "" {
		occurredAt, id, err := decodeCursor(cursor)
		if err != nil {
			return nil, httpx.BadRequest("cursor 不合法")
		}
		params.HasCursor = true
		params.CursorOccurredAt = occurredAt
		params.CursorID = id
	}
	rows, err := s.queries.ListNotificationsByUser(ctx, params)
	if err != nil {
		log.Error().Err(err).Str("user_id", userID.String()).Msg("notification.List")
		return nil, httpx.Internal("查询通知失败")
	}
	unread, err := s.queries.CountUnreadNotificationsByUser(ctx, userID)
	if err != nil {
		log.Error().Err(err).Str("user_id", userID.String()).Msg("notification.List: unread")
		return nil, httpx.Internal("查询未读通知失败")
	}
	response := &ListResponse{Items: make([]Response, 0, len(rows)), Unread: unread}
	if int32(len(rows)) > limit {
		last := rows[limit-1]
		response.NextCursor = encodeCursor(last.LastOccurredAt, last.ID)
		rows = rows[:limit]
	}
	for i := range rows {
		response.Items = append(response.Items, toResponse(&rows[i]))
	}
	return response, nil
}

func (s *Service) MarkRead(ctx context.Context, userID, notificationID uuid.UUID) (*Response, error) {
	lookup := db.NotificationForUserParams{ID: notificationID, UserID: userID}
	current, err := s.queries.GetNotificationForUser(ctx, lookup)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("通知不存在")
		}
		log.Error().Err(err).Str("notification_id", notificationID.String()).Msg("notification.MarkRead: lookup")
		return nil, httpx.Internal("查询通知失败")
	}
	if current.SourceAlertID != nil {
		if _, err := s.queries.MarkAgentAvailabilityAlertRead(ctx, db.MarkAgentAvailabilityAlertReadParams{
			ID: *current.SourceAlertID, CreatorID: userID,
		}); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil, httpx.NotFound("通知不存在")
			}
			log.Error().Err(err).Str("notification_id", notificationID.String()).Msg("notification.MarkRead: alert")
			return nil, httpx.Internal("更新通知失败")
		}
	} else if _, err := s.queries.MarkNotificationRead(ctx, lookup); err != nil {
		log.Error().Err(err).Str("notification_id", notificationID.String()).Msg("notification.MarkRead")
		return nil, httpx.Internal("更新通知失败")
	}
	updated, err := s.queries.GetNotificationForUser(ctx, lookup)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, httpx.NotFound("通知不存在")
		}
		log.Error().Err(err).Str("notification_id", notificationID.String()).Msg("notification.MarkRead: reload")
		return nil, httpx.Internal("查询通知失败")
	}
	response := toResponse(&updated)
	return &response, nil
}

func toResponse(row *db.NotificationWithResource) Response {
	payload := map[string]any{}
	if len(row.Payload) > 0 {
		if err := json.Unmarshal(row.Payload, &payload); err != nil || payload == nil {
			payload = map[string]any{}
		}
	}
	response := Response{
		ID:   row.ID.String(),
		Kind: row.Kind,
		Resource: Resource{
			Type: row.ResourceType,
			ID:   row.ResourceID.String(),
			Slug: row.AgentSlug,
			Name: row.AgentName,
		},
		Payload:         payload,
		OccurrenceCount: row.OccurrenceCount,
		LastOccurredAt:  row.LastOccurredAt.UTC().Format(time.RFC3339Nano),
		CreatedAt:       row.CreatedAt.UTC().Format(time.RFC3339Nano),
	}
	if row.ReadAt != nil {
		readAt := row.ReadAt.UTC().Format(time.RFC3339Nano)
		response.ReadAt = &readAt
	}
	if row.SourceAlertID != nil {
		alertID := row.SourceAlertID.String()
		response.SourceAlertID = &alertID
	}
	return response
}

func encodeCursor(occurredAt time.Time, id uuid.UUID) string {
	raw := strconv.FormatInt(occurredAt.UTC().UnixMicro(), 10) + ":" + id.String()
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeCursor(cursor string) (time.Time, uuid.UUID, error) {
	if len(cursor) > 128 {
		return time.Time{}, uuid.Nil, errors.New("cursor is too long")
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}
	micros, rawID, found := strings.Cut(string(raw), ":")
	if !found {
		return time.Time{}, uuid.Nil, errors.New("cursor is malformed")
	}
	occurredMicros, err := strconv.ParseInt(micros, 10, 64)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}
	id, err := uuid.Parse(rawID)
	if err != nil {
		return time.Time{}, uuid.Nil, err
	}
	return time.UnixMicro(occurredMicros).UTC(), id, nil
}
