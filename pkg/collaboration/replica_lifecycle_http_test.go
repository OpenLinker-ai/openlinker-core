package collaboration_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/OpenLinker-ai/openlinker-core/pkg/coreapi"
)

func TestWorkReplicaDrainKeepsSharedAssembly(t *testing.T) {
	for _, path := range []string{"read", "tick"} {
		t.Run(path, func(t *testing.T) {
			c := b1Start(t)
			parent := c.parent(1)
			child, _ := c.submitChild(parent, "D", 0, true)
			draft := c.write(c.assembly(parent, 0), 201)
			c.request(parent, 0)
			c.write(c.consent("D", "agree"), 200)
			c.cfg.WorkItemsMode = "drain"
			require.Equal(t, "drain", c.get("B", "/capabilities", 200)["mode"])
			if path == "read" {
				c.get("B", parent+"/parts", 200)
				c.get("D", child, 200)
			} else {
				require.NoError(t, collaboration.NewHandler(c.pool, c.cfg, nil).Tick(t.Context()))
			}
			c.cfg.WorkItemsMode = "on"
			current := c.current(parent)
			require.NotNil(t, current)
			require.Equal(t, draft["draft_id"], current["draft_id"])
			require.Equal(t, "ready", current["state"])
			require.NotNil(t, current["submission"])
			c.mode("drain", "on")
			c.mode("on", "on")
			require.Nil(t, c.current(parent))
		})
	}
}

func TestWorkReplicaNarrowingDoesNotCloseSharedFlow(t *testing.T) {
	for _, mode := range []string{"drain", "finishing", "sessions-disabled", "sessions-finishing", "tick"} {
		t.Run(mode, func(t *testing.T) {
			p := newFlowProbe(t)
			started := p.start(1)
			cfg, err := config.Load()
			require.NoError(t, err)
			switch mode {
			case "drain":
				cfg.WorkItemsMode = "drain"
			case "finishing":
				cfg.WorkExtensions = "sessions:on,flows:finishing"
			case "sessions-finishing":
				cfg.WorkExtensions = "sessions:finishing,flows:on"
			default:
				cfg.WorkExtensions = "flows:on"
			}
			if mode == "tick" {
				p.exec("UPDATE work_flows SET next_at=clock_timestamp()-interval '1 second' WHERE id=$1", p.flow)
				require.NoError(t, collaboration.NewHandler(p.pool, cfg, p.runtime).Tick(p.ctx))
			} else {
				srv := echo.New()
				ctx, stop := context.WithCancel(p.ctx)
				stop()
				coreapi.Register(ctx, srv, p.pool, cfg, coreapi.Options{CoreInstanceID: uuid.New()})
				p.api[1] = srv
				caps := p.request(1, "L", "/capabilities", "", "", nil)
				require.Equal(t, 200, caps.code)
				require.NotContains(t, caps.body["allowed_actions"], "flow.create")
				require.NotContains(t, caps.body["allowed_actions"], "gate.confirm")
				require.Contains(t, caps.body["allowed_actions"], "flow.cancel")
				if mode != "drain" {
					manifest := collaboration.NewHandler(p.pool, cfg, p.runtime).Manifest(p.ctx)
					require.Equal(t, "finishing", manifest.Features.WorkExtensions["flows"])
				}
				r := p.request(1, "L", p.root()+"/flows/"+p.flow, "", "", nil)
				require.Contains(t, []int{200, 404}, r.code)
				require.NotContains(t, r.body, "stages")
				require.NotContains(t, r.body, "session_id")
			}
			p.count(1, "SELECT count(*) FROM work_flows WHERE id=$1 AND canceled_at IS NULL AND status='ready_for_executor'", p.flow)
			after := p.detail()
			require.Equal(t, started["plan_revision"], after["plan_revision"])
			require.Equal(t, flowGateAt(started, 0)["gate_id"], flowGateAt(after, 0)["gate_id"])
			require.Equal(t, "ready_for_executor", after["status"])
		})
	}
}
