package runtime

import (
	"errors"
	"net/http"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"

	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/httpx"
)

func TestWorkFlowOrdinaryReadRoundTripsAndErrors(t *testing.T) {
	ctx := t.Context()
	userID, agentID, runID := uuid.New(), uuid.New(), uuid.New()
	owner := runtimeFakeRow{values: runtimeRunRowValues(runID, userID, agentID, "running")}
	other := runtimeFakeRow{values: runtimeRunRowValues(runID, uuid.New(), agentID, "running")}
	storeErr := errors.New("unavailable")
	for _, read := range []struct {
		name, listMessage string
		call              func(*Service) error
	}{
		{"events", "查询调用事件失败", func(s *Service) error { _, err := s.ListRunEvents(ctx, userID, runID, 2, 7); return err }},
		{"messages", "查询运行消息失败", func(s *Service) error { _, err := s.ListRunMessages(ctx, userID, runID); return err }},
		{"artifacts", "查询运行产物失败", func(s *Service) error { _, err := s.ListRunArtifacts(ctx, userID, runID); return err }},
	} {
		t.Run(read.name, func(t *testing.T) {
			for _, tc := range []struct {
				name              string
				run               runtimeFakeRow
				queryErr, rowsErr error
				wantStatus, lists int
				wantMessage       string
			}{
				{"success", owner, nil, nil, 0, 3, ""},
				{"foreign", other, nil, nil, http.StatusNotFound, 0, "调用记录不存在"},
				{"missing_or_private", runtimeFakeRow{err: pgx.ErrNoRows}, nil, nil, http.StatusNotFound, 0, "调用记录不存在"},
				{"lookup_error", runtimeFakeRow{err: storeErr}, nil, nil, http.StatusInternalServerError, 0, "查询调用记录失败"},
				{"query_error", owner, storeErr, nil, http.StatusInternalServerError, 1, read.listMessage},
				{"iteration_error", owner, nil, storeErr, http.StatusInternalServerError, 1, read.listMessage},
			} {
				t.Run(tc.name, func(t *testing.T) {
					rows := &runtimeFakeRows{err: tc.rowsErr}
					store := &runtimeFakeDBTX{rows: []runtimeFakeRow{tc.run}, queryErr: tc.queryErr, queryRows: []pgx.Rows{rows}}
					expectedRows := [][]any{{runID}}
					if tc.wantStatus == 0 {
						store.rows = append(store.rows, owner, runtimeFakeRow{err: pgx.ErrNoRows})
						store.queryRows = append(store.queryRows, &runtimeFakeRows{}, &runtimeFakeRows{})
						expectedRows = append(expectedRows, []any{runID}, []any{agentID})
					}
					err := read.call(&Service{queries: db.New(store)})
					if tc.wantStatus == 0 {
						require.NoError(t, err)
						require.Equal(t, [][]any{{runID, userID}, {runID}}, store.queryArgs[1:])
					} else {
						var failure *httpx.HTTPError
						require.ErrorAs(t, err, &failure)
						require.Equal(t, tc.wantStatus, failure.Status)
						require.Equal(t, tc.wantMessage, failure.Message)
					}
					require.Equal(t, expectedRows, store.queryRowArgs)
					require.Equal(t, tc.lists, store.queryCalls)
					if tc.lists > 0 {
						args := []any{runID}
						if read.name == "events" {
							args = append(args, int32(2), int32(7))
						}
						require.Equal(t, args, store.queryArgs[0])
						if tc.queryErr == nil {
							require.True(t, rows.closed)
						}
					}
				})
			}
		})
	}
	store := &runtimeFakeDBTX{rows: []runtimeFakeRow{owner}}
	_, err := (&Service{queries: db.New(store)}).ListRunEvents(ctx, userID, runID, -1, 7)
	requireRuntimeHTTPStatus(t, err, http.StatusBadRequest)
	require.Empty(t, store.queryArgs)
}
