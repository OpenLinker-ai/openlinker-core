package interaction

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestPolicyRequiresOneEnforceableFeatureSet(t *testing.T) {
	question := []string{Feature, QuestionFeature}
	tools := []string{Feature, BoundMCPFeature, "mcp_bindings.v1", "delegated_run_read.v1"}
	policy := Policy{Enabled: true, Rules: Rules{Owner: Rule{Question: true, BoundMCP: "ask"}}}
	_, err := policy.validate([][]string{question, tools})
	require.Error(t, err)
	both := append(append([]string{}, tools...), QuestionFeature)
	required, err := policy.validate([][]string{both})
	require.NoError(t, err)
	require.ElementsMatch(t, both, required)
	for _, r := range []Rule{
		{BoundMCP: "auto"}, {SandboxTool: "auto"}, {SandboxApprover: "anyone"},
		{SandboxTool: "ask"}, {Question: true, BoundMCP: "unknown"},
	} {
		_, err = (Policy{Enabled: true, Rules: Rules{Invited: r}}).validate([][]string{both})
		require.Error(t, err)
	}
	_, err = (Policy{Enabled: true, Rules: Rules{Invited: Rule{SandboxTool: "auto"}}}).validate([][]string{{Feature, SandboxToolFeature}})
	require.Error(t, err)
}

func TestDeciderNeverUsesWorkerSuppliedUserOrEscalates(t *testing.T) {
	user, owner := uuid.New(), uuid.New()
	rule := Rule{Question: true, BoundMCP: "ask", SandboxTool: "ask", SandboxApprover: "executor"}
	for _, tc := range []struct {
		kind, environment string
		want              uuid.UUID
	}{
		{"question", "sandbox", user}, {"approval", "sandbox", user}, {"approval", "owner_credentials", owner},
		{"approval", "external", owner}, {"question", "external", uuid.Nil}, {"approval", "unexpected", uuid.Nil},
	} {
		require.Equal(t, tc.want, rule.decider(tc.kind, tc.environment, user, owner))
	}
	rule.SandboxApprover = "owner"
	require.Equal(t, owner, rule.decider("approval", "sandbox", user, owner))
	rule.SandboxTool = "deny"
	require.Equal(t, uuid.Nil, rule.decider("approval", "sandbox", user, owner))
	rule.Question = false
	require.Equal(t, uuid.Nil, rule.decider("question", "sandbox", user, owner))
}

func TestBudgetNeverExtendsAndRejectsZeroOrOverflow(t *testing.T) {
	now := time.Date(2026, 12, 1, 8, 30, 0, 0, time.UTC)
	for _, tc := range []struct {
		budget                         int64
		run, attempt, previous, expect time.Duration
	}{
		{5000, 20 * time.Second, 10 * time.Second, 0, 5*time.Second - returnMargin},
		{30000, 20 * time.Second, 10 * time.Second, 0, 10*time.Second - returnMargin},
		{30000, 3 * time.Second, 10 * time.Second, 0, 3*time.Second - returnMargin},
		{30000, 30 * time.Second, 10 * time.Second, 2 * time.Second, 2 * time.Second},
		{0, 10 * time.Second, 10 * time.Second, 0, 0},
		{returnMargin.Milliseconds(), 10 * time.Second, 10 * time.Second, 0, 0},
		{1 << 62, 10 * time.Second, 10 * time.Second, 0, 0},
		{10000, returnMargin, 10 * time.Second, 0, 0},
		{10000, 10 * time.Second, 10 * time.Second, -time.Second, 0},
	} {
		var previous time.Time
		if tc.previous != 0 {
			previous = now.Add(tc.previous)
		}
		deadline, ok := budgetDeadline(now, now.Add(tc.run), now.Add(tc.attempt), previous, tc.budget)
		require.Equal(t, tc.expect > 0, ok, "%+v", tc)
		if ok {
			require.Equal(t, now.Add(tc.expect), deadline)
		}
	}
}

func TestStrictPrivateInputs(t *testing.T) {
	for _, body := range []string{
		`{"decision":"approve","uid":"other"}`,
		`{"decision":"approve"}{}`,
		`{"decision":"deny","decision":"approve"}`,
		`{"Decision":"approve"}`,
		`{"decision":null}`,
		`null`,
		strings.Repeat(" ", 65536) + `{}`,
	} {
		var v Answer
		require.Error(t, Decode(strings.NewReader(body), &v), body[:min(40, len(body))])
	}
	for _, tc := range []struct {
		kind     string
		decision string
		text     string
		ok       bool
	}{
		{"question", "answer", "answer", true}, {"question", "approve", "", false}, {"question", "deny", "", true},
		{"approval", "approve", "", true}, {"approval", "deny", "", true}, {"approval", "answer", "text", false},
		{"approval", "approve", "injected", false}, {"question", "answer", "  ", false}, {"question", "answer", strings.Repeat("a", 8193), false},
	} {
		require.Equal(t, tc.ok, (Answer{Decision: tc.decision, Answer: tc.text}).validFor(tc.kind))
	}
}
