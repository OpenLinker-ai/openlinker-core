package collaboration

import (
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/OpenLinker-ai/openlinker-core/pkg/attachment"
	db "github.com/OpenLinker-ai/openlinker-core/pkg/db/generated"
	"github.com/OpenLinker-ai/openlinker-core/pkg/runtime"
)

type sessionTurn struct {
	ID, Run, Status string
	Started         time.Time
	Finished        *time.Time
	Input, Output   M
	Restricted      bool
	Projection      runtime.RunProjection
}

func sessionLoadTurn(c *command, s *sessionRecord, tid string) (*sessionTurn, error) {
	if !isID(tid) {
		return nil, sessionUnavailable()
	}
	t := &sessionTurn{ID: tid}
	if !s.Reserved {
		if err := c.tx.QueryRow(c.ctx, "SELECT work_session_private_root($1,$2)", s.Owner, s.Root).Scan(&t.Restricted); err != nil {
			return nil, err
		}
	}
	var raw []byte
	err := c.tx.QueryRow(c.ctx, `SELECT r.id::text,r.status,r.started_at,r.finished_at,
		CASE WHEN NOT $6 AND jsonb_typeof(r.input)='object' THEN r.input END,
		CASE WHEN NOT $6 AND jsonb_typeof(r.output)='object' THEN r.output END`+sessionTurnFrom+" AND t.id=$5", s.ID, s.Owner, s.Agent, s.Root, tid, t.Restricted).Scan(&t.Run, &t.Status, &t.Started, &t.Finished, &t.Input, &raw)
	if err != nil || t.Restricted {
		return t, err
	}
	if len(raw) > 0 {
		if err := json.Unmarshal(raw, &t.Output); err != nil {
			return nil, err
		}
	}
	t.Projection, err = runtime.RunRecordProjection(c.ctx, db.New(c.tx), uuid.MustParse(c.actor), db.Run{
		ID: uuid.MustParse(t.Run), AgentID: uuid.MustParse(s.Agent), Status: t.Status, Output: raw,
	})
	if err != nil {
		return nil, err
	}
	return t, nil
}

type sessionFile struct {
	ID, Kind, Name, Text string
}

func (t *sessionTurn) files(c *command, s *sessionRecord) ([]sessionFile, error) {
	files := []sessionFile{}
	if t.Restricted {
		return files, nil
	}
	for _, f := range c.runtime.WorkSessionFiles(uuid.MustParse(s.Owner), uuid.MustParse(t.Run), t.Input) {
		name := attachment.SanitizeFilename(f.Name)
		if !sessionTextSafe(name) {
			name = "attachment"
		}
		files = append(files, sessionFile{ID: f.ID, Kind: "attachment", Name: name})
	}
	artifacts, err := t.artifactFiles(c, s)
	if err != nil {
		return nil, err
	}
	return append(files, artifacts...), nil
}

func (t *sessionTurn) project(c *command, s *sessionRecord) (M, error) {
	activity := []M{}
	var err error
	if !t.Restricted {
		activity, err = t.sessionActivity(c)
		if err != nil {
			return nil, err
		}
	}
	files, err := t.files(c, s)
	if err != nil {
		return nil, err
	}
	names := make([]M, 0, len(files))
	for _, f := range files {
		names = append(names, M{"file_id": f.ID, "kind": f.Kind, "name": f.Name})
	}
	input, _ := t.Projection.Input.Object(t.Input)
	output, _ := t.Projection.Output.Object(t.Output)
	return M{"turn_id": t.ID, "status": t.Status, "created_at": t.Started.UTC(), "finished_at": t.Finished,
		"input": sessionPublicText(input), "output": sessionPublicText(output), "activity": activity, "files": names}, nil
}

func sessionDownload(c *command) error {
	if err := sessionQuery(c); err != nil {
		return err
	}
	s, err := sessionLoad(c, str(c.target, "session_id"), false, false)
	if err != nil {
		return err
	}
	fid := str(c.target, "file_id")
	if !isID(fid) {
		return sessionUnavailable()
	}
	t, err := sessionLoadTurn(c, s, str(c.target, "turn_id"))
	if err != nil {
		return err
	}
	files, err := t.files(c, s)
	if err != nil {
		return err
	}
	for _, f := range files {
		if f.ID != fid {
			continue
		}
		var body io.Reader
		if f.Kind == "attachment" {
			reader, err := c.runtime.OpenWorkSessionFile(uuid.MustParse(s.Owner), uuid.MustParse(t.Run), t.Input, fid)
			if err != nil {
				return sessionUnavailable()
			}
			defer reader.Close()
			body = reader
		} else {
			body = strings.NewReader(f.Text)
		}
		header := c.http.Response().Header()
		header.Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": f.Name}))
		header.Set("Content-Security-Policy", "default-src 'none'; sandbox")
		header.Set("X-Content-Type-Options", "nosniff")
		header.Set("Cache-Control", "private, no-store")
		return c.http.Stream(http.StatusOK, "application/octet-stream", body)
	}
	return sessionUnavailable()
}
