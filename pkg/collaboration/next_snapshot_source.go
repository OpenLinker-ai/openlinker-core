package collaboration

import (
	"time"

	"github.com/jackc/pgx/v5"
)

func init() {
	nextRead("/snapshot-candidates", "snapshots", func(c *command) (M, error) { return nextSnapshotSources(c, false) })
	nextRead("/snapshot-sources", "snapshots", func(c *command) (M, error) { return nextSnapshotSources(c, true) })
	nextRead("/snapshot-declarations", "snapshots", nextSnapshotDeclarations)
	nextAction("snapshot.declare", nextSnapshotDeclare, nextSnapshotDeclareGuard)
	nextAction("snapshot.undeclare", nextSnapshotUndeclare, nextSnapshotUndeclareGuard)
}

type nextSnapshotSource struct {
	ref, body, digest, declaration                         string
	version, revision, policy, member, declarationRevision int64
	expires                                                time.Time
}

const nextSnapshotOrigin = ` FROM work_source_rights r
	JOIN work_source_policy policy ON policy.singleton AND policy.allowed AND policy.generation=r.policy_generation
	JOIN people owner ON owner.user_id=r.author_id AND owner.epoch=r.author_epoch AND owner.member_generation=r.member_generation
	JOIN work_sessions s ON s.id=r.session_id AND s.owner_id=r.author_id AND s.owner_epoch=r.author_epoch AND s.reserved
	JOIN work_session_roots root ON root.session_id=s.id AND root.owner_id=s.owner_id AND root.root_context_id=s.root_context_id
	JOIN work_session_turns t ON t.id=r.source_ref AND t.session_id=s.id AND t.run_id=r.run_id AND t.executor_id=s.owner_id
		AND NOT t.legacy AND num_nonnulls(t.proposal_id,t.proposer_id,t.proposal_version,t.confirmer_id,t.reference_id,t.resend_of)=0
	JOIN runs run ON run.id=t.run_id AND run.user_id=t.executor_id AND run.agent_id=s.agent_id
		AND run.source='web' AND run.replay_of_run_id IS NULL AND jsonb_typeof(run.input->'message')='string'
		AND run.input=jsonb_build_object('message',run.input->'message') AND btrim(run.input->>'message')<>''
	JOIN a2a_context_mappings ctx ON ctx.run_id=run.id AND ctx.user_id=s.owner_id AND ctx.agent_id=s.agent_id
		AND ctx.root_context_id=s.root_context_id AND ctx.parent_run_id IS NULL AND ctx.caller_agent_id IS NULL AND ctx.source='a2a_protocol'
	JOIN run_authorization_basis basis ON basis.run_id=run.id AND basis.basis=r.basis
		AND basis.grant_id IS NOT DISTINCT FROM r.grant_id AND basis.grant_version IS NOT DISTINCT FROM r.grant_version
	JOIN agents agent ON agent.id=s.agent_id AND (r.basis<>'owner' OR agent.creator_id=s.owner_id)
	LEFT JOIN collaboration_grants g ON g.id=r.grant_id AND g.version=r.grant_version AND g.status='active'
		AND g.resource_id=s.agent_id AND g.grantee_id=s.owner_id AND g.owner_id=agent.creator_id
	LEFT JOIN work_source_declarations d ON d.source_ref=r.source_ref AND d.author_id=r.author_id
		AND d.author_epoch=r.author_epoch AND d.source_version=r.source_version AND d.policy_generation=r.policy_generation AND d.revoked_at IS NULL
	WHERE r.deployment=$1 AND r.expires_at>$2 AND r.revoked_at IS NULL AND r.direct
		AND r.allowed_field='message' AND r.transfer_scope='single_account' AND r.rule_version='lf-nfc-u17-v1'
		AND (r.basis<>'grant' OR g.id IS NOT NULL AND (g.expires_at IS NULL OR g.expires_at>$2))
		AND ($3::text='*' OR r.author_id::text=ANY(string_to_array($3,',')))`

func (s *nextSnapshotSource) statement(c *command) string {
	return c.digest("snapshot.statement", []any{"original-single-recipient-irretrievable-7d-v1",
		c.actor, c.epoch, s.member, s.ref, s.version, s.revision, s.policy, s.digest, s.expires.UnixMicro(), nextShareTextRule})
}

func nextSnapshotLoadSources(c *command, ref string) ([]nextSnapshotSource, error) {
	if !nextSnapshotNew(c) {
		return nil, fail(403, "feature_unavailable")
	}
	if ref != "" {
		if !isID(ref) {
			return nil, fail(404, "unavailable")
		}
		_, err := c.tx.Exec(c.ctx, `SELECT source_ref FROM work_source_rights WHERE source_ref=$1 AND deployment=$2
			AND author_id=$3 AND author_epoch=$4 FOR UPDATE`, ref, c.deployment, c.actor, c.epoch)
		if err != nil {
			return nil, err
		}
		if _, err = c.tx.Exec(c.ctx, `SELECT id FROM work_source_declarations WHERE source_ref=$1 AND author_id=$2 AND author_epoch=$3
			AND revoked_at IS NULL FOR UPDATE`, ref, c.actor, c.epoch); err != nil {
			return nil, err
		}
		if _, err = c.tx.Exec(c.ctx, `SELECT g.id FROM collaboration_grants g JOIN work_source_rights r ON r.grant_id=g.id
			WHERE r.source_ref=$1 AND r.author_id=$2 AND r.author_epoch=$3 FOR SHARE OF g`, ref, c.actor, c.epoch); err != nil {
			return nil, err
		}
	}
	if err := c.resample(); err != nil {
		return nil, err
	}
	scope, err := nextSnapshotScopeFilter(c)
	if err != nil {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, `WITH people AS (`+nextSnapshotPeople+`)
		SELECT r.source_ref::text,run.input->>'message',r.body_digest,coalesce(d.id::text,''),r.source_version,r.revision,
			r.policy_generation,r.member_generation,coalesce(d.revision,0),least(r.expires_at,d.expires_at,g.expires_at)
			`+nextSnapshotOrigin+scope+`
			AND r.author_id=$4 AND r.author_epoch=$5 AND r.changed_at IS NULL AND r.body_digest IS NOT NULL
			AND ($6::uuid IS NULL OR r.source_ref=$6) AND (d.id IS NULL OR d.expires_at>$2)
			ORDER BY r.created_at DESC,r.source_ref DESC`,
		c.deployment, c.now, c.cfg.WorkNextPilotUsers, c.actor, c.epoch, nullableID(ref))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var sources []nextSnapshotSource
	for rows.Next() {
		var s nextSnapshotSource
		if err = rows.Scan(&s.ref, &s.body, &s.digest, &s.declaration, &s.version, &s.revision, &s.policy, &s.member,
			&s.declarationRevision, &s.expires); err != nil {
			return nil, err
		}
		s.body = nextShareText(s.body)
		s.expires = s.expires.UTC()
		if s.digest == nextSnapshotDigest(c, s.ref, s.body) && sessionTextSafe(s.body) && !nextSnapshotCredential.MatchString(s.body) {
			sources = append(sources, s)
		}
	}
	return sources, rows.Err()
}

func nextSnapshotSources(c *command, declared bool) (M, error) {
	if err := c.reviewPageQuery(); err != nil {
		return nil, err
	}
	sources, err := nextSnapshotLoadSources(c, "")
	if err != nil {
		return nil, err
	}
	items := make([]M, 0, len(sources))
	for _, s := range sources {
		if declared != (s.declaration != "") {
			continue
		}
		row := M{"source_ref": s.ref, "source_version": s.version, "allowed_field": "message", "expires_at": s.expires}
		if declared {
			row["text"] = s.body
		} else {
			row["T"] = sessionVersion("T", s.revision)
			row["statement_ref"] = s.statement(c)
		}
		items = append(items, row)
	}
	return c.page(items)
}

func nextSnapshotDeclarations(c *command) (M, error) {
	if err := c.reviewPageQuery(); err != nil {
		return nil, err
	}
	rows, err := c.tx.Query(c.ctx, `SELECT id::text,source_ref::text,source_version,revision,expires_at
		FROM work_source_declarations WHERE deployment=$1 AND author_id=$2 AND author_epoch=$3
		AND revoked_at IS NULL AND expires_at>$4 ORDER BY created_at DESC,id DESC`, c.deployment, c.actor, c.epoch, c.now)
	if err != nil {
		return nil, err
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (M, error) {
		var declaration, source string
		var version, revision int64
		var expires time.Time
		if err := row.Scan(&declaration, &source, &version, &revision, &expires); err != nil {
			return nil, err
		}
		return M{"declaration_ref": declaration, "source_ref": source, "source_version": version, "T": sessionVersion("T", revision),
			"expires_at": expires.UTC(), "allowed": []string{"snapshot.undeclare"}}, nil
	})
	if err != nil {
		return nil, err
	}
	return c.page(items)
}

func nextSnapshotCandidate(c *command, result M) (*nextSnapshotSource, error) {
	ref := str(c.target, "source_ref")
	if !isID(ref) {
		return nil, fail(404, "unavailable")
	}
	policy, _, err := nextSnapshotAuthorize(c, c.actor)
	if err != nil {
		return nil, err
	}
	if !policy.allowed {
		return nil, fail(404, "unavailable")
	}
	sources, err := nextSnapshotLoadSources(c, ref)
	if err != nil {
		return nil, err
	}
	if len(sources) != 1 {
		return nil, fail(404, "unavailable")
	}
	s := sources[0]
	if result != nil {
		if s.declaration == "" || s.declaration != str(result, "declaration_ref") || s.declarationRevision != num(result, "revision") {
			return nil, fail(404, "unavailable")
		}
		return &s, nil
	}
	if err = c.match("T", s.revision); err != nil {
		return nil, err
	}
	if s.declaration != "" || s.version != num(c.input, "source_version") || str(c.input, "statement_ref") != s.statement(c) {
		return nil, nextSnapshotChanged()
	}
	return &s, nil
}

func nextSnapshotDeclareGuard(c *command, result M) error {
	_, err := nextSnapshotCandidate(c, result)
	return err
}

func nextSnapshotDeclare(c *command) (M, error) {
	s, err := nextSnapshotCandidate(c, nil)
	if err != nil {
		return nil, err
	}
	declaration := id()
	tag, err := c.tx.Exec(c.ctx, `INSERT INTO work_source_declarations
		(id,deployment,source_ref,source_version,author_id,author_epoch,policy_generation,statement_ref,revision,created_at,expires_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT DO NOTHING`,
		declaration, c.deployment, s.ref, s.version, c.actor, c.epoch, s.policy, s.statement(c), s.revision+1, c.now, s.expires)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, nextSnapshotChanged()
	}
	tag, err = c.tx.Exec(c.ctx, `UPDATE work_source_rights SET revision=revision+2 WHERE source_ref=$1 AND revision=$2
		AND revoked_at IS NULL AND changed_at IS NULL AND expires_at>clock_timestamp()`, s.ref, s.revision)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, nextSnapshotChanged()
	}
	return M{"declaration_ref": declaration, "revision": s.revision + 1, "expires_at": s.expires}, nil
}

func nextSnapshotUndeclareGuard(c *command, result M) error {
	ref := str(c.target, "declaration_ref")
	if !isID(ref) {
		return fail(404, "unavailable")
	}
	var revision int64
	var closed bool
	err := c.tx.QueryRow(c.ctx, `SELECT revision,revoked_at IS NOT NULL FROM work_source_declarations
		WHERE id=$1 AND deployment=$2 AND author_id=$3 AND author_epoch=$4 FOR UPDATE`, ref, c.deployment, c.actor, c.epoch).Scan(&revision, &closed)
	if err != nil {
		return nextSnapshotError(err)
	}
	if err = c.resample(); err != nil {
		return err
	}
	if result != nil && closed {
		return nil
	}
	if closed {
		return nextSnapshotChanged()
	}
	return c.match("T", revision)
}

func nextSnapshotUndeclare(c *command) (M, error) {
	if err := nextSnapshotUndeclareGuard(c, nil); err != nil {
		return nil, err
	}
	ref := str(c.target, "declaration_ref")
	if _, err := c.tx.Exec(c.ctx, `UPDATE work_source_declarations SET revoked_at=$2,revision=revision+1 WHERE id=$1`, ref, c.now); err != nil {
		return nil, err
	}
	if _, err := c.tx.Exec(c.ctx, `DELETE FROM work_share_previews WHERE declaration_id=$1`, ref); err != nil {
		return nil, err
	}
	if _, err := c.tx.Exec(c.ctx, `UPDATE work_share_snapshots SET body=NULL,body_bytes=0,closed_at=$2,revision=revision+1,end_reason='lost'
		WHERE declaration_id=$1 AND closed_at IS NULL`, ref, c.now); err != nil {
		return nil, err
	}
	return M{"closed": true}, nil
}
