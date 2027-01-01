package collaboration_test

import (
	"fmt"
	"testing"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/stretchr/testify/require"
)

func (p *flowProbe) closeOtherDeskDuties() {
	p.t.Helper()
	path := "/sessions/" + p.session
	for _, v := range p.get("L", path, 200)["members"].([]any) {
		m := v.(flowJSON)
		if m["member_id"] == p.member && m["status"] == "active" {
			p.write(flowWrite{"L", "session.remove", path + "/members/" + p.member + "/remove", fmt.Sprint(m["version"]), flowJSON{"session_id": p.session, "member_id": p.member}, flowJSON{}}, 200)
			break
		}
	}
	p.write(flowWrite{"L", "session.archive", path + "/archive", p.get("L", path, 200)["revision"].(string), flowJSON{"session_id": p.session}, flowJSON{"archived": true}}, 200)
	p.exec("UPDATE agents SET lifecycle_status='disabled' WHERE creator_id=$1", p.users["L"])
}

func TestNextDeskFrozenFlowResponsibilitiesHTTP(t *testing.T) {
	for _, condition := range []string{"frozen", "canceled", "body_ended", "hold_ended"} {
		t.Run(condition, func(t *testing.T) {
			deskSourcesSetup(t, "WORK_FLOW_TEST_DATABASE_URL")
			p := newFlowProbe(t)
			api := deskSourceServers(t, p.pool, p.runtime)
			p.start(1)
			collaboration.FlowUnmappedLaunchForTest(t, p.pool, p.flow, true)
			p.detail()
			cfg, err := config.Load()
			require.NoError(t, err)
			h := collaboration.NewHandler(p.pool, cfg, p.runtime)
			if condition == "frozen" {
				p.exec("UPDATE users SET disabled_at=clock_timestamp() WHERE id=$1", p.users["O"])
			} else {
				p.write(flowWrite{"O", "item.cancel", p.root() + "/cancel", p.rev(), flowJSON{"item_id": p.item}, flowJSON{"owner_term": p.terms["O"], "reason_code": "changed_scope"}}, 200)
			}
			for range 2 {
				require.NoError(t, h.Tick(p.ctx))
			}
			if condition == "frozen" {
				p.count(1, "SELECT count(*) FROM work_items WHERE id=$1 AND frozen_at IS NOT NULL AND closed_at IS NULL", p.item)
			}
			p.closeOtherDeskDuties()
			require.NoError(t, h.Tick(p.ctx))
			switch condition {
			case "body_ended":
				p.exec("UPDATE work_items SET body_until=clock_timestamp() WHERE id=$1", p.item)
			case "hold_ended":
				p.exec("UPDATE work_items SET body_until=clock_timestamp(),hold_until=clock_timestamp() WHERE id=$1", p.item)
			}
			p.count(1, `SELECT count(*) FROM work_flows f JOIN work_launches l ON l.flow_id=f.id JOIN work_stops s ON s.launch_id=l.id
    WHERE f.id=$1 AND f.status='reconciling' AND l.state='unknown' AND s.status='unknown'`, p.flow)
			before := deskFlowRows(t, api[0], p.tokens["L"], condition)
			for _, page := range []string{"/handover", "/closeout"} {
				require.Equal(t, false, before[page+" cleared"])
				require.Equal(t, "unresolved", before[page+" coverage"])
			}
			p.checkPendingDesk(api, "L", "reconciling")
			other := deskFlowRows(t, api[1], p.tokens["outsider"], "unrelated")
			require.NotContains(t, other, "/handover row")
			require.NotContains(t, other, "/closeout row")
		})
	}
}
