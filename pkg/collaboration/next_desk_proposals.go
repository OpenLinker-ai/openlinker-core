package collaboration

import (
	"fmt"
	"github.com/jackc/pgx/v5"
)

func init() { deskSource("proposals", deskProposals) }

const deskProposalCandidates = `WITH pending(key,subject,object,root,member,author,epoch,generation,state,revision,since,expires) AS (
 SELECT 'p:'||p.id::text,'proposal',p.id,p.session_id,p.member_id,p.proposer_id,p.epoch,ps.generation,p.state,p.version,p.created_at,p.expires_at
 FROM work_session_proposals p
 JOIN work_session_proposal_scopes ps ON ps.proposal_id=p.id AND ps.session_id=p.session_id AND ps.kind='files'
 JOIN work_sessions s ON s.id=p.session_id
 WHERE p.state='pending' AND p.expires_at>$3 AND (p.proposer_id=$1 AND p.epoch=$2 OR s.owner_id=$1 AND s.owner_epoch=$2)
 UNION ALL
 SELECT 'u:'||u.upload_id::text,'upload',u.upload_id,u.session_id,u.member_id,u.user_id,u.epoch,u.generation,u.state,u.revision,u.created_at,u.expires_at
 FROM work_proposal_uploads u
 WHERE u.user_id=$1 AND u.epoch=$2 AND u.state IN ('uploading','ready') AND u.expires_at>$3
)
SELECT p.key,p.subject,p.object::text,p.member::text,p.since,p.expires,p.state,p.revision,
 s.id::text,s.owner_id::text,s.owner_epoch,s.agent_id::text,s.revision,s.reserved,s.state,
 x.node_id::text,x.credential_id::text,x.worker_id,x.isolation_ref,x.policy_version,x.cost_cents,
 x.allow_files,x.state,x.generation,x.incarnation,x.closed_at IS NOT NULL,x.native_generation,
 x.generation=p.generation AND m.role='proposer' AND m.status='active' AND m.version=3 AND m.ended_at IS NULL
FROM pending p JOIN work_sessions s ON s.id=p.root
JOIN work_session_members m ON m.id=p.member AND m.session_id=p.root AND m.user_id=p.author AND m.epoch=p.epoch
JOIN work_session_scopes x ON x.session_id=p.root
WHERE ($4::text[] IS NULL AND p.key>$5 OR p.key=ANY($4)) ORDER BY p.key LIMIT $6`

type deskProposal struct {
	action  deskAction
	session sessionRecord
	live    bool
}

func deskProposals(c *command, q deskQuery) ([]deskAction, string, error) {
	rows, err := c.tx.Query(c.ctx, deskProposalCandidates, c.actor, c.epoch, c.now, q.Keys, q.After, max(q.Limit, len(q.Keys)))
	if err != nil {
		return nil, "", err
	}
	choices, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (deskProposal, error) {
		var choice deskProposal
		a, s := &choice.action, &choice.session
		x := new(freshScope)
		s.scope = x
		var subject, member, state string
		var version int64
		if err := row.Scan(&a.Key, &subject, &a.Object, &member, &a.Since, &a.Hard, &state, &version,
			&s.ID, &s.Owner, &s.OwnerEpoch, &s.Agent, &s.Revision, &s.Reserved, &s.State,
			&x.node, &x.token, &x.worker, &x.isolation, &x.policy, &x.cost,
			&x.files, &x.state, &x.generation, &x.incarnation, &x.closed, &x.nativeGeneration, &choice.live); err != nil {
			return choice, err
		}
		a.Occurrence = fmt.Sprint(a.Key, ".", member, ".", x.generation)
		a.Version = fmt.Sprint(state, ".", version, ".", s.Revision)
		a.Target = M{"session_id": s.ID}
		a.Lane, a.Role, a.Route = "mine", "author", "sharing"
		s.Role, s.Member = "proposer", member
		if subject == "upload" {
			a.Kind, a.Condition = "proposal_upload", sessionVersion("U", version)
			a.Target["upload_id"] = a.Object
		} else {
			a.Target["proposal_id"] = a.Object
			a.Condition = sessionVersion("Q", version)
			if s.Owner == c.actor {
				s.Role, s.Member = "owner", ""
				a.Kind, a.Role = "file_proposal", "owner"
			} else {
				a.Kind, a.Lane, a.Reason = "file_proposal_wait", "waiting", "proposal_pending"
			}
		}
		return choice, nil
	})
	if err != nil {
		return nil, "", err
	}
	out := make([]deskAction, 0, len(choices))
	checked := map[string]bool{}
	for i := range choices {
		choice := &choices[i]
		s, a := &choice.session, choice.action
		if !choice.live || s.scope.incarnation != c.incarnation || !proposalAvailable(c, s) {
			return nil, "", fail(503, "source_unavailable")
		}
		send, ok := checked[s.ID]
		if !ok {
			if _, err = freshCurrentAudience(c, s); err != nil {
				return nil, "", err
			}
			send = proposalCanAdopt(c, s)
			checked[s.ID] = send
		}
		switch a.Kind {
		case "proposal_upload":
			a.Allowed = deskLegal(c, "proposal.cancel")
		case "file_proposal":
			a.Allowed = deskLegal(c, "proposal.decline")
			if send && q.Purpose == "desk" {
				a.Allowed = append(a.Allowed, deskLegal(c, "proposal.preview")...)
			}
		default:
			a.Allowed = deskLegal(c, "proposal.withdraw")
		}
		if len(a.Allowed) == 0 {
			return nil, "", fail(503, "source_unavailable")
		}
		out = append(out, a)
	}
	return deskNextRows(q, out)
}
