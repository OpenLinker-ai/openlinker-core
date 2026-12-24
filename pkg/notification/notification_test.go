package notification

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"

	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

func TestCursorRoundTripAndRejection(t *testing.T) {
	occurredAt := time.Date(2026, 12, 23, 9, 30, 15, 123456000, time.UTC)
	id := uuid.New()
	decodedAt, decodedID, err := decodeCursor(encodeCursor(occurredAt, id))
	if err != nil || !decodedAt.Equal(occurredAt) || decodedID != id {
		t.Fatalf("round trip = %v %v %v", decodedAt, decodedID, err)
	}
	for _, invalid := range []string{
		"not-a-cursor",
		"bm90LWEtY3Vyc29y",
		"MTIzNDU2",
		"YWJjOjEyMw",
		strings.Repeat("a", 200),
	} {
		if _, _, err := decodeCursor(invalid); err == nil {
			t.Fatalf("cursor %q must be rejected", invalid)
		}
	}
}

func TestAgentRunWaitingCarriesOnlyTheReason(t *testing.T) {
	ownerID, agentID := uuid.New(), uuid.New()
	occurrence := AgentRunWaiting(ownerID, agentID, "offline")
	if occurrence.UserID != ownerID || occurrence.ResourceID != agentID || occurrence.Kind != KindAgentRunWaiting ||
		occurrence.ResourceType != ResourceTypeAgent || occurrence.MergeKey != "agent:"+agentID.String()+":offline" {
		t.Fatalf("occurrence = %+v", occurrence)
	}
	if len(occurrence.Payload) != 1 || occurrence.Payload["waiting_reason"] != "offline" {
		t.Fatalf("payload = %v", occurrence.Payload)
	}
	if MergeWindow != 30*time.Minute {
		t.Fatalf("merge window = %s", MergeWindow)
	}
}

func TestRecordRejectsIncompleteOccurrence(t *testing.T) {
	for _, occurrence := range []Occurrence{
		{},
		{UserID: uuid.New(), Kind: KindAgentRunWaiting, ResourceType: ResourceTypeAgent, MergeKey: "key"},
		{UserID: uuid.New(), ResourceID: uuid.New(), ResourceType: ResourceTypeAgent, MergeKey: "key"},
		{UserID: uuid.New(), ResourceID: uuid.New(), Kind: KindAgentRunWaiting, ResourceType: ResourceTypeAgent},
	} {
		if err := Record(context.Background(), nil, occurrence); err == nil {
			t.Fatalf("incomplete occurrence %+v must be rejected before any statement", occurrence)
		}
	}
}

type recordingService struct {
	listed, marked int
	limit          int32
	cursor         string
}

func (s *recordingService) List(_ context.Context, _ uuid.UUID, limit int32, cursor string) (*ListResponse, error) {
	s.listed++
	s.limit, s.cursor = limit, cursor
	return &ListResponse{Items: []Response{}}, nil
}

func (s *recordingService) MarkRead(context.Context, uuid.UUID, uuid.UUID) (*Response, error) {
	s.marked++
	return &Response{}, nil
}

func TestHandlerAcceptsOnlyWebSessions(t *testing.T) {
	userID := uuid.New()
	for _, tc := range []struct {
		method     string
		authMethod string
		want       int
	}{
		{"jwt", "jwt", http.StatusOK},
		{"user token", "user_token", http.StatusUnauthorized},
		{"unknown", "", http.StatusUnauthorized},
	} {
		t.Run(tc.method, func(t *testing.T) {
			svc := &recordingService{}
			e := echo.New()
			e.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
			NewHandler(svc).Register(e.Group("/api/v1"), func(next echo.HandlerFunc) echo.HandlerFunc {
				return func(c echo.Context) error {
					c.Set(string(httpx.CtxKeyUserID), userID.String())
					if tc.authMethod != "" {
						c.Set(string(httpx.CtxKeyAuthMethod), tc.authMethod)
					}
					return next(c)
				}
			})
			list := httptest.NewRecorder()
			e.ServeHTTP(list, httptest.NewRequest(http.MethodGet, "/api/v1/notifications?limit=7&cursor=abc", nil))
			read := httptest.NewRecorder()
			e.ServeHTTP(read, httptest.NewRequest(http.MethodPost, "/api/v1/notifications/"+uuid.NewString()+"/read", nil))
			if list.Code != tc.want || read.Code != tc.want {
				t.Fatalf("list = %d read = %d, want %d", list.Code, read.Code, tc.want)
			}
			reached := tc.want == http.StatusOK
			if (svc.listed == 1) != reached || (svc.marked == 1) != reached {
				t.Fatalf("service reached: listed=%d marked=%d", svc.listed, svc.marked)
			}
			if reached && (svc.limit != 7 || svc.cursor != "abc") {
				t.Fatalf("limit = %d cursor = %q", svc.limit, svc.cursor)
			}
		})
	}
}

func TestHandlerRejectsInvalidInput(t *testing.T) {
	svc := &recordingService{}
	e := echo.New()
	e.HTTPErrorHandler = func(err error, c echo.Context) { _ = httpx.SendError(c, err) }
	NewHandler(svc).Register(e.Group("/api/v1"), func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			c.Set(string(httpx.CtxKeyUserID), uuid.NewString())
			c.Set(string(httpx.CtxKeyAuthMethod), "jwt")
			return next(c)
		}
	})
	for _, request := range []*http.Request{
		httptest.NewRequest(http.MethodGet, "/api/v1/notifications?limit=0", nil),
		httptest.NewRequest(http.MethodGet, "/api/v1/notifications?limit=-3", nil),
		httptest.NewRequest(http.MethodGet, "/api/v1/notifications?limit=many", nil),
		httptest.NewRequest(http.MethodPost, "/api/v1/notifications/not-a-uuid/read", nil),
	} {
		response := httptest.NewRecorder()
		e.ServeHTTP(response, request)
		if response.Code != http.StatusBadRequest {
			t.Fatalf("%s %s = %d, want 400", request.Method, request.URL, response.Code)
		}
	}
	if svc.listed != 0 || svc.marked != 0 {
		t.Fatalf("invalid input reached the service: %+v", svc)
	}
}
