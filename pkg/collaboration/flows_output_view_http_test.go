package collaboration_test

import (
	"encoding/json"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestFlowHTTPStageOutputOfAnotherCreatorsAgentIsFiltered(t *testing.T) {
	p := newFlowProbe(t)
	d := p.start(1)
	p.write(p.confirm(d, 0), 200)
	d = p.drive(0)
	run := flowStageAt(d, 0)["run_id"]
	const output = `{"result":"derived flow-cred-51ab77e0 kept","amount":12345678901234567890,"headers":{"Authorization":"Bearer flow-cred-51ab77e0"}}`
	p.exec("UPDATE workflow_run_steps SET output=$2::jsonb WHERE workflow_run_id=$1", run, output)
	p.exec("UPDATE workflow_runs SET output=$2::jsonb WHERE id=$1", run, output)
	shown := func() string {
		data, err := json.Marshal(flowStageAt(p.detail(), 0)["output"])
		require.NoError(t, err)
		return string(data)
	}
	require.Contains(t, shown(), "flow-cred-51ab77e0")
	other := uuid.NewString()
	p.exec("INSERT INTO users(id,email,display_name,password_hash,is_creator,creator_verified) VALUES($1,$2,'other','fixture',true,true)", other, other+"@example.invalid")
	p.exec("UPDATE agents SET creator_id=$2,visibility='public' WHERE id=$1", p.agent, other)
	require.NotContains(t, shown(), "flow-cred-51ab77e0")
	require.Contains(t, shown(), "derived [redacted] kept")
}
