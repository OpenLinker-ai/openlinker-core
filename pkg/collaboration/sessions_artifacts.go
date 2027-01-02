package collaboration

import (
	"github.com/google/uuid"

	"github.com/OpenLinker-ai/openlinker-core/pkg/attachment"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

func init() {
	addRead(sessionPath+"/turns/:turn_id/files/:file_id/preview", "sessions", sessionArtifactPreview)
	addRead(sessionPath+"/turns/:turn_id/artifact-status", "sessions", sessionArtifactStatus)
	onTick(func(c *command) error {
		if c.mode == "blocked" || c.feature("sessions") == "disabled" {
			return nil
		}
		return runtime.ReconcileRuntimeArtifacts(c.ctx, c.tx)
	})
}

func sessionArtifactName(name string) string {
	name = attachment.SanitizeFilename(name)
	if name == "" || !sessionTextSafe(name) {
		return "artifact.txt"
	}
	return name
}

func (t *sessionTurn) artifactFiles(c *command, s *sessionRecord) ([]sessionFile, error) {
	if !s.Reserved || t.Restricted || t.Status != "success" {
		return nil, nil
	}
	items, err := runtime.ReadSessionArtifacts(c.ctx, c.tx, t.Run, s.ID, s.Owner)
	if err != nil {
		return nil, fail(503, "unavailable")
	}
	files := make([]sessionFile, 0, len(items))
	for _, item := range items {
		item.Body, _ = t.Projection.Output.Text(item.Body)
		item.Name = t.Projection.ArtifactTitle(item.Name)
		if item.Body == "" || !sessionTextSafe(item.Body) {
			continue
		}
		binding := c.digest("session.artifact", []any{c.incarnation, c.actor, c.epoch, s.ID, s.OwnerEpoch, s.Member, t.ID, item.ID, item.Revision})
		id := uuid.NewSHA1(uuid.NameSpaceOID, []byte(binding)).String()
		files = append(files, sessionFile{ID: id, Kind: "artifact", Name: sessionArtifactName(item.Name), Text: item.Body})
	}
	return files, nil
}

func sessionArtifactPreview(c *command) (M, error) {
	if err := sessionQuery(c); err != nil {
		return nil, err
	}
	s, err := sessionLoad(c, str(c.target, "session_id"), false, false)
	if err != nil {
		return nil, err
	}
	fid := str(c.target, "file_id")
	if !isID(fid) {
		return nil, sessionUnavailable()
	}
	t, err := sessionLoadTurn(c, s, str(c.target, "turn_id"))
	if err != nil {
		return nil, err
	}
	files, err := t.artifactFiles(c, s)
	if err != nil {
		return nil, err
	}
	for _, f := range files {
		if f.ID == fid {
			return M{"file_id": f.ID, "kind": f.Kind, "name": f.Name, "text": f.Text}, nil
		}
	}
	return nil, sessionUnavailable()
}

func sessionArtifactStatus(c *command) (M, error) {
	if err := sessionQuery(c); err != nil {
		return nil, err
	}
	s, err := sessionLoad(c, str(c.target, "session_id"), false, false)
	if err != nil {
		return nil, err
	}
	if s.Role != "owner" || s.Owner != c.actor {
		return nil, sessionUnavailable()
	}
	t, err := sessionLoadTurn(c, s, str(c.target, "turn_id"))
	if err != nil {
		return nil, err
	}
	if t.Restricted {
		return nil, sessionUnavailable()
	}
	ready, err := runtime.RuntimeArtifactStorage(c.ctx, c.tx)
	if err != nil {
		return nil, fail(503, "unavailable")
	}
	sql := `SELECT o.id::text,o.title,'incomplete','unverified_history'
		FROM run_artifacts o WHERE o.run_id=$1 AND o.artifact_type='text'`
	if ready {
		sql += ` AND NOT EXISTS (SELECT FROM runtime_artifact_sources s WHERE s.run_id=o.run_id
			AND (s.artifact_id=o.id OR o.source_artifact_id IS NULL AND s.source_artifact_id IS NULL AND s.name=o.title))
			UNION ALL SELECT s.id::text,s.name,s.state,s.reason FROM runtime_artifact_sources s WHERE s.run_id=$1`
	}
	rows, err := c.tx.Query(c.ctx, sql+" ORDER BY 1", t.Run)
	if err != nil {
		return nil, fail(503, "unavailable")
	}
	defer rows.Close()
	items := []M{}
	for rows.Next() {
		var id, name, state, reason string
		if err = rows.Scan(&id, &name, &state, &reason); err != nil {
			return nil, err
		}
		items = append(items, M{"item_ref": id, "name": sessionArtifactName(t.Projection.ArtifactTitle(name)), "state": state, "reason": reason, "private_path": "/api/v1/runs/" + t.Run + "/artifacts"})
	}
	return M{"items": items}, rows.Err()
}
