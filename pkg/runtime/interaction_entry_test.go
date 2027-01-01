package runtime

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestInteractionEntryRequiresIsolatedAsyncSource(t *testing.T) {
	ctx := context.Background()
	trusted := WithInteractionWait(ctx)
	id := uuid.New()
	rest := &RunRequest{CreationProtocol: "rest", CreationMethod: "runs.create"}
	private := &RunRequest{CreationProtocol: "session", CreationMethod: "session.send"}
	options := createRunOptions{allowOfflineQueuedRuntime: true, ownerOfflineWaitWindow: true, caller: callerAuthority{entry: restAsync}}
	require.True(t, interactionCanWait(ctx, options, rest, "web"))
	require.False(t, interactionCanWait(ctx, options, rest, "mcp"))
	for _, tag := range []string{"sync", "delegated", "mcp", "workflow", "replay", "a2a", "work_session"} {
		t.Run(tag, func(t *testing.T) {
			c := options
			r := *rest
			switch tag {
			case "sync":
				c.caller.entry = restSync
			case "delegated":
				c.delegation = &Delegation{}
			case "mcp":
				c.caller.entry = protocolMCP
				r.CreationProtocol = "mcp"
			case "workflow":
				c.singleAcceptedExecution = true
			case "replay":
				c.replayOfRunID = &id
			case "a2a":
				r.CreationProtocol = "a2a"
				c.caller.entry = protocolA2A
			case "work_session":
				c.workSession = &workSessionCreation{}
			}
			require.False(t, interactionCanWait(trusted, c, &r, "web"))
		})
	}
	session := createRunOptions{allowOfflineQueuedRuntime: true}
	require.False(t, interactionCanWait(ctx, session, private, "web"))
	require.True(t, interactionCanWait(trusted, session, private, "web"))
	private.A2AContext = &RunA2AContextRequest{RootContextID: "shared"}
	require.False(t, interactionCanWait(trusted, session, private, "web"))
}
