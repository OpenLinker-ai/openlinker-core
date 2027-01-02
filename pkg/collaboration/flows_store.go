package collaboration

import (
	"bytes"
	"encoding/json"
	"errors"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/OpenLinker-ai/openlinker-core/pkg/workflow"
)

type flowRecord struct {
	ID, ItemID, Lead, Session, Status        string
	Version, Revision, Incarnation, Delivery int64
	Paused, Interrupted                      bool
	Created, Next                            time.Time
	Canceled                                 *time.Time
	Stages                                   []*flowStage
}

type flowStage struct {
	ID, Ref, Run, Status string
	Ordinal, Generation  int64
	Definition           workflow.WorkStage
	Input                M
	Dependencies         []any
	Current              *int64
	Gate                 *flowGate
	Launch               flowLaunch
}

type flowLaunch struct {
	ID, Stage, Key, State, Gate, Ref, Run string
	Ordinal, Generation                   int64
}

type flowGate struct {
	ID, Stage, Answer, Member, Binding, Status        string
	Round, Version, Revision                          int64
	Upstream                                          *int64
	Question, Evidence, Choice, Note                  *string
	Audience                                          M
	Options                                           []any
	Created                                           time.Time
	Material, AnswerBy, Answered, ConfirmBy, Consumed *time.Time
}

func flowDecode(b []byte, out any) error {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	return dec.Decode(out)
}

func flowIDs(c *command, query string, args ...any) ([]string, error) {
	rows, err := c.tx.Query(c.ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func flowReadHead(c *command, flowID string, locked bool) (*flowRecord, error) {
	q := `SELECT id::text,item_id::text,executor_term::text,session_id::text,status,version,plan_revision,incarnation,delivery_version,
		paused,canceled_at,created_at,next_at,EXISTS(SELECT FROM work_flow_interrupts b WHERE b.flow_id=f.id)
		FROM work_flows f WHERE f.id=$1`
	if locked {
		q += " FOR UPDATE OF f"
	}
	f := &flowRecord{}
	err := c.tx.QueryRow(c.ctx, q, flowID).Scan(&f.ID, &f.ItemID, &f.Lead, &f.Session, &f.Status, &f.Version, &f.Revision, &f.Incarnation, &f.Delivery,
		&f.Paused, &f.Canceled, &f.Created, &f.Next, &f.Interrupted)
	return f, err
}

func flowLoadGate(row pgx.CollectableRow) (*flowGate, error) {
	g := &flowGate{}
	var options []byte
	err := row.Scan(&g.ID, &g.Stage, &g.Round, &g.Version, &g.Revision, &g.Upstream, &g.Answer, &g.Member, &g.Audience, &g.Question, &g.Evidence,
		&options, &g.Binding, &g.Choice, &g.Note, &g.Created, &g.Material, &g.AnswerBy, &g.Answered, &g.ConfirmBy, &g.Consumed, &g.Status)
	if err != nil {
		return nil, err
	}
	return g, flowDecode(options, &g.Options)
}

const flowGateSelect = `SELECT g.id::text,g.stage_id::text,g.round,g.version,g.plan_revision,g.upstream_generation,COALESCE(g.answer_term::text,''),
	COALESCE(g.member_id::text,''),g.actual_audience,g.question,g.evidence,g.options,g.binding,g.choice,g.note,g.created_at,
	g.material_until,g.answer_by,g.answered_at,g.confirm_by,g.consumed_at,g.status FROM work_gates g `

func flowLaunches(c *command, flowID string, all bool) ([]flowLaunch, error) {
	rows, err := c.tx.Query(c.ctx, `SELECT l.id::text,l.stage_id::text,l.engine_id::text,l.state,COALESCE(l.gate_id::text,''),
		COALESCE(l.input_ref,''),COALESCE(l.run_id::text,''),l.ordinal,l.generation
		FROM work_launches l JOIN work_stages s ON s.id=l.stage_id WHERE l.flow_id=$1 AND ($2 OR s.is_current)
		ORDER BY l.id FOR UPDATE OF l`, flowID, all)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[flowLaunch])
}

func flowLoad(c *command, flowID string) (*flowRecord, error) {
	f, err := flowReadHead(c, flowID, true)
	if err != nil {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT s.id::text,s.ordinal,s.generation,s.workflow_id,s.definition_id,s.version,s.expected_current_version,
		s.input,s.input_ref,s.max_attempts,s.policy,s.dependencies,s.status,COALESCE(s.run_id::text,''),v.version
		FROM work_stages s LEFT JOIN workflows w ON w.id=s.workflow_id AND w.status='active'
		LEFT JOIN workflow_versions v ON v.id=w.current_version_id
		WHERE s.flow_id=$1 AND s.is_current ORDER BY s.id FOR UPDATE OF s`, flowID)
	if err != nil {
		return nil, err
	}
	f.Stages, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (*flowStage, error) {
		s := &flowStage{}
		d := &s.Definition
		var input, deps []byte
		if err := row.Scan(&s.ID, &s.Ordinal, &s.Generation, &d.WorkflowID, &d.DefinitionID, &d.Version, &d.ExpectedCurrentVersion,
			&input, &s.Ref, &d.MaxAttempts, &d.Policy, &deps, &s.Status, &s.Run, &s.Current); err != nil {
			return nil, err
		}
		if err := flowDecode(input, &s.Input); err != nil {
			return nil, err
		}
		return s, flowDecode(deps, &s.Dependencies)
	})
	if err != nil {
		return nil, err
	}
	sort.Slice(f.Stages, func(i, j int) bool { return f.Stages[i].Ordinal < f.Stages[j].Ordinal })
	byID := map[string]*flowStage{}
	for j, s := range f.Stages {
		if s.Ordinal != int64(j+1) {
			return nil, fail(503, "inconsistent_flow")
		}
		byID[s.ID] = s
	}
	if len(byID) == 0 {
		return nil, fail(503, "inconsistent_flow")
	}
	rows, err = c.tx.Query(c.ctx, flowGateSelect+`JOIN work_stages s ON s.id=g.stage_id WHERE s.flow_id=$1 AND s.is_current
		AND g.round=(SELECT max(x.round) FROM work_gates x WHERE x.stage_id=g.stage_id) ORDER BY g.id FOR UPDATE OF g`, flowID)
	if err != nil {
		return nil, err
	}
	gates, err := pgx.CollectRows(rows, flowLoadGate)
	if err != nil {
		return nil, err
	}
	for _, g := range gates {
		byID[g.Stage].Gate = g
	}
	launches, err := flowLaunches(c, flowID, false)
	if err != nil {
		return nil, err
	}
	if len(launches) != len(byID) {
		return nil, fail(503, "inconsistent_flow")
	}
	for _, l := range launches {
		byID[l.Stage].Launch = l
	}
	return f, c.resample()
}

func (f *flowRecord) current() *flowStage {
	for _, s := range f.Stages {
		if s.Status != "success" {
			return s
		}
	}
	return f.Stages[len(f.Stages)-1]
}

func (f *flowRecord) stage(stageID string) *flowStage {
	for _, s := range f.Stages {
		if s.ID == stageID {
			return s
		}
	}
	return nil
}

func flowUpdate(c *command, f *flowRecord, status string) error {
	f.Status = status
	if flowTerminal(status) || status == "stopping" {
		f.Paused = false
	}
	return c.tx.QueryRow(c.ctx, `UPDATE work_flows SET status=$2,version=version+1,plan_revision=$3,paused=$4,canceled_at=$5,
		updated_at=clock_timestamp(),next_at=clock_timestamp() WHERE id=$1 RETURNING version,next_at`, f.ID, status, f.Revision, f.Paused, f.Canceled).Scan(&f.Version, &f.Next)
}

func flowStageStatus(c *command, s *flowStage, status string) error {
	if s.Status == status {
		return nil
	}
	_, err := c.tx.Exec(c.ctx, "UPDATE work_stages SET status=$2 WHERE id=$1", s.ID, status)
	if err == nil {
		s.Status = status
	}
	return err
}

func flowResultFor(f *flowRecord, s *flowStage) M {
	m := M{"item_id": f.ItemID, "flow_id": f.ID, "stage_id": s.ID, "gate_id": nil, "status": f.Status, "paused": f.Paused, "version": f.Version, "plan_revision": f.Revision, "generation": s.Generation}
	if s.Gate != nil {
		m["gate_id"] = s.Gate.ID
	}
	return m
}

func flowGone(err error) bool {
	if errors.Is(err, pgx.ErrNoRows) {
		return true
	}
	p := knownProblem(err)
	return p != nil && p.status == 404
}

func flowSession(c *command, i *item, f *flowRecord) (bool, error) {
	l := i.seat("L")
	if f.Interrupted || f.Incarnation != c.incarnation || l == nil || l.ID != f.Lead || i.seat("O") == nil || i.Frozen || i.cleared(c.now) {
		return false, nil
	}
	if _, err := sessionFlowAccess(c, f.Session, l.UserID, l.Epoch, "", 0, ""); err != nil {
		if flowGone(err) {
			return false, nil
		}
		return false, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT DISTINCT g.member_id::text,g.answer_term::text FROM work_gates g JOIN work_stages s ON s.id=g.stage_id
		WHERE s.flow_id=$1 AND s.is_current AND g.answer_term IS NOT NULL AND g.status IN ('pending','answered','consumed')
		ORDER BY g.member_id::text,g.answer_term::text`, f.ID)
	if err != nil {
		return false, err
	}
	type pair struct{ Member, Term string }
	all, err := pgx.CollectRows(rows, pgx.RowToStructByPos[pair])
	if err != nil {
		return false, err
	}
	for _, p := range all {
		t := i.byTerm(p.Term)
		if t == nil || t.UserID == l.UserID {
			return false, nil
		}
		if _, err := sessionFlowAccess(c, f.Session, l.UserID, l.Epoch, t.UserID, t.Epoch, p.Member); err != nil {
			if flowGone(err) {
				return false, nil
			}
			return false, err
		}
	}
	return true, nil
}

func flowForItem(c *command, i *item, flowID string) (*flowRecord, bool, error) {
	head, err := flowReadHead(c, flowID, false)
	if err != nil {
		return nil, false, err
	}
	if head.ItemID != i.ID {
		return nil, false, fail(404, "unavailable")
	}
	access, err := flowSession(c, i, head)
	if err != nil {
		return nil, false, err
	}
	f, err := flowLoad(c, flowID)
	if err != nil {
		return nil, false, err
	}
	if f.Version != head.Version || f.Interrupted != head.Interrupted {
		return nil, false, errLockSetChanged
	}
	return f, access, nil
}

func flowInvalidatePreview(c *command, i *item) error {
	if _, err := c.tx.Exec(c.ctx, "DELETE FROM work_previews WHERE item_id=$1 AND used_at IS NULL", i.ID); err != nil {
		return err
	}
	return c.bump(i)
}
