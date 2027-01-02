package workflow

import (
	"context"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type WorkNodeChange struct {
	Key    string   `json:"key"`
	Fields []string `json:"fields"`
}

type WorkDefinitionChanges struct {
	CurrentID      uuid.UUID        `json:"current_definition_id"`
	CurrentVersion int32            `json:"current_version"`
	Fields         []string         `json:"fields"`
	Added          []string         `json:"added"`
	Removed        []string         `json:"removed"`
	Modified       []WorkNodeChange `json:"modified"`
}

func CompareWorkStage(ctx context.Context, tx pgx.Tx, actor uuid.UUID, stage WorkStage, current int64) (*WorkDefinitionChanges, error) {
	if tx == nil || actor == uuid.Nil || stage.WorkflowID == uuid.Nil || stage.DefinitionID == uuid.Nil || stage.Version < 1 || stage.ExpectedCurrentVersion != stage.Version || current <= int64(stage.Version) {
		return nil, nil
	}
	var changes WorkDefinitionChanges
	err := tx.QueryRow(ctx, `WITH versions AS (
        SELECT a.id AS before_id, b.id AS after_id, b.version, array_remove(ARRAY[
            CASE WHEN a.name IS DISTINCT FROM b.name THEN 'name' END,
            CASE WHEN a.description IS DISTINCT FROM b.description THEN 'description' END,
            CASE WHEN a.semantics IS DISTINCT FROM b.semantics THEN 'semantics' END,
            CASE WHEN a.edges IS DISTINCT FROM b.edges THEN 'edges' END,
            CASE WHEN a.output_mapping IS DISTINCT FROM b.output_mapping THEN 'output_mapping' END
        ],NULL) AS fields
        FROM workflows w
        JOIN workflow_versions a ON a.workflow_id=w.id AND a.id=$3 AND a.version=$4
        JOIN workflow_versions b ON b.workflow_id=w.id AND b.id=w.current_version_id AND b.version=$5
        WHERE w.id=$1 AND w.user_id=$2 AND w.status='active'
    ), old_nodes AS (
        SELECT n.* FROM workflow_version_nodes n JOIN versions v ON n.workflow_version_id=v.before_id
    ), new_nodes AS (
        SELECT n.* FROM workflow_version_nodes n JOIN versions v ON n.workflow_version_id=v.after_id
    ), nodes AS (
        SELECT coalesce(a.node_key,b.node_key) AS key, a.id IS NULL AS added, b.id IS NULL AS removed, array_remove(ARRAY[
            CASE WHEN a.node_type IS DISTINCT FROM b.node_type THEN 'type' END,
            CASE WHEN a.agent_id IS DISTINCT FROM b.agent_id THEN 'agent' END,
            CASE WHEN a.title IS DISTINCT FROM b.title THEN 'title' END,
            CASE WHEN a.config IS DISTINCT FROM b.config THEN 'config' END,
            CASE WHEN a."position" IS DISTINCT FROM b."position" THEN 'position' END
        ],NULL) AS fields
        FROM old_nodes a FULL JOIN new_nodes b ON a.node_key=b.node_key
    )
    SELECT v.after_id,v.version,v.fields,
        ARRAY(SELECT key FROM nodes WHERE added ORDER BY key),
        ARRAY(SELECT key FROM nodes WHERE removed ORDER BY key),
        COALESCE((SELECT jsonb_agg(jsonb_build_object('key',key,'fields',fields) ORDER BY key)
            FROM nodes WHERE NOT added AND NOT removed AND cardinality(fields)>0),'[]'::jsonb)
    FROM versions v`, stage.WorkflowID, actor, stage.DefinitionID, stage.Version, current).
		Scan(&changes.CurrentID, &changes.CurrentVersion, &changes.Fields, &changes.Added, &changes.Removed, &changes.Modified)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &changes, nil
}
