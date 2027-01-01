package workflow_test

import (
	"context"
	"encoding/binary"
	"math"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func laggingClockPool(t *testing.T, lag time.Duration) *pgxpool.Pool {
	t.Helper()
	setupWorkflowTestDB(t)
	config, err := pgxpool.ParseConfig(os.Getenv("TEST_DATABASE_URL"))
	require.NoError(t, err)
	config.AfterConnect = func(_ context.Context, conn *pgx.Conn) error {
		conn.TypeMap().RegisterType(&pgtype.Type{
			Name: "timestamptz", OID: pgtype.TimestamptzOID,
			Codec: laggingTimestampCodec{Codec: &pgtype.TimestamptzCodec{}, lag: lag},
		})
		return nil
	}
	pool, err := pgxpool.NewWithConfig(context.Background(), config)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	return pool
}

type laggingTimestampCodec struct {
	pgtype.Codec
	lag time.Duration
}

func (c laggingTimestampCodec) FormatSupported(format int16) bool {
	return format == pgtype.BinaryFormatCode
}

func (c laggingTimestampCodec) PlanEncode(m *pgtype.Map, oid uint32, format int16, value any) pgtype.EncodePlan {
	if plan := c.Codec.PlanEncode(m, oid, format, value); plan != nil {
		return laggingEncodePlan{plan: plan, lag: c.lag}
	}
	return nil
}

func (c laggingTimestampCodec) PlanScan(m *pgtype.Map, oid uint32, format int16, target any) pgtype.ScanPlan {
	if plan := c.Codec.PlanScan(m, oid, format, target); plan != nil {
		return laggingScanPlan{plan: plan, lag: c.lag}
	}
	return nil
}

type laggingEncodePlan struct {
	plan pgtype.EncodePlan
	lag  time.Duration
}

func (p laggingEncodePlan) Encode(value any, buf []byte) ([]byte, error) {
	encoded, err := p.plan.Encode(value, buf)
	if err != nil || len(encoded) != len(buf)+8 {
		return encoded, err
	}
	return append(encoded[:len(buf)], shiftTimestamp(encoded[len(buf):], p.lag)...), nil
}

type laggingScanPlan struct {
	plan pgtype.ScanPlan
	lag  time.Duration
}

func (p laggingScanPlan) Scan(src []byte, target any) error {
	if len(src) == 8 {
		src = shiftTimestamp(src, -p.lag)
	}
	return p.plan.Scan(src, target)
}

func shiftTimestamp(wire []byte, by time.Duration) []byte {
	micros := int64(binary.BigEndian.Uint64(wire))
	if micros != math.MaxInt64 && micros != math.MinInt64 {
		micros += by.Microseconds()
	}
	return binary.BigEndian.AppendUint64(nil, uint64(micros))
}
