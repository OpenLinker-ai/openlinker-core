package collaboration

import (
	"errors"

	"github.com/jackc/pgx/v5"
)

const (
	deskRollback   = "ROLLBACK TO SAVEPOINT desk_source"
	deskLockLimit  = "SET LOCAL lock_timeout='45ms'"
	deskQueryLimit = "SET LOCAL statement_timeout='470ms'"
	deskFlowOrder  = "SET LOCAL join_collapse_limit=1"
)

func deskPlanSettings(c *command, source string) []string {
	var settings []string
	if source == "flows" {
		settings = append(settings, deskFlowOrder)
	}
	if (source == "work" || source == "flows") && c.nextState != nil && c.nextState.deskEmptyEstimate {
		settings = append(settings, "SET LOCAL jit=off", "SET LOCAL enable_nestloop=off")
	}
	return settings
}

func (q deskQuery) canRestart(c *command, source string) bool {
	if q.Purpose != "desk" || len(q.Keys) != 0 {
		return false
	}
	switch source {
	case "flows", "sessions":
		return c.nextState != nil && c.nextState.deskScopes != nil
	case "work", "operations", "rosters", "access", "inclusions", "delegation":
		return true
	}
	return false
}

func deskHasScopes(c *command) (bool, error) {
	if c.nextState != nil && c.nextState.deskScopes != nil {
		return *c.nextState.deskScopes, nil
	}
	return freshInstalled(c)
}

type deskSourceRows struct {
	pgx.Rows
	stream pgx.BatchResults
	last   error
}

func (r *deskSourceRows) Close() {
	if r.stream == nil {
		return
	}
	r.Rows.Close()
	r.last = r.stream.Close()
	r.stream = nil
}

func (r *deskSourceRows) Next() bool {
	if r.Rows.Next() {
		return true
	}
	r.Close()
	return false
}

func (r *deskSourceRows) Err() error {
	if err := r.Rows.Err(); err != nil {
		return err
	}
	return r.last
}

func (q deskQuery) firstRows(c *command, sql string, args ...any) (pgx.Rows, error) {
	if q.restart == "" {
		return c.tx.Query(c.ctx, sql, args...)
	}
	batch := &pgx.Batch{}
	batch.Queue(deskRollback)
	batch.Queue(deskLockLimit)
	batch.Queue(deskQueryLimit)
	for _, setting := range deskPlanSettings(c, q.restart) {
		batch.Queue(setting)
	}
	before := batch.Len()
	batch.Queue(sql, args...)
	results := c.tx.SendBatch(c.ctx, batch)
	for range before {
		if _, err := results.Exec(); err != nil {
			return nil, errors.Join(err, results.Close())
		}
	}
	rows, err := results.Query()
	if err != nil {
		return nil, errors.Join(err, results.Close())
	}
	return &deskSourceRows{Rows: rows, stream: results}, nil
}
