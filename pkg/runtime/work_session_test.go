package runtime

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/attachment"
	"github.com/OpenLinker-ai/openlinker-core/pkg/auth"
)

func TestWorkSessionAttachmentsRequireOwnerLiveBindingAndExactRun(t *testing.T) {
	base, err := os.Getwd()
	require.NoError(t, err)
	dir, err := os.MkdirTemp(base, ".work-session-attachments-")
	require.NoError(t, err)
	defer os.RemoveAll(dir)
	store, err := attachment.Open(attachment.Config{Dir: filepath.Join(dir, "files"), MinFreeBytes: -1})
	require.NoError(t, err)
	defer store.Close()
	links, err := attachment.NewLinks("https://files.example.test")
	require.NoError(t, err)
	service := &Service{attachments: attachment.RunBinder{Store: store, Links: links}}
	owner, run := uuid.New(), uuid.New()
	payload := []byte("%PDF-1.5\nsynthetic evidence")
	file, err := store.Put(t.Context(), owner, "report.pdf", bytes.NewReader(payload))
	require.NoError(t, err)
	link := links.Link(file.Token)
	input := map[string]any{"message": link, "file_urls": []any{link, link, "https://elsewhere.test/document"}}
	require.Empty(t, service.WorkSessionFiles(owner, run, input))
	require.NoError(t, store.Bind(run, []string{file.ID}))
	require.Empty(t, service.WorkSessionFiles(uuid.New(), run, input))
	require.Empty(t, service.WorkSessionFiles(owner, uuid.New(), input))
	require.Empty(t, service.WorkSessionFiles(owner, run, map[string]any{"message": link}))
	files := service.WorkSessionFiles(owner, run, input)
	require.Len(t, files, 1)
	require.NotEmpty(t, files[0].ID)
	require.NotEqual(t, file.Token, files[0].ID)
	require.Equal(t, "report.pdf", files[0].Name)
	_, err = service.OpenWorkSessionFile(owner, uuid.New(), input, files[0].ID)
	require.Error(t, err)
	_, err = service.OpenWorkSessionFile(owner, run, input, uuid.NewString())
	require.Error(t, err)
	reader, err := service.OpenWorkSessionFile(owner, run, input, files[0].ID)
	require.NoError(t, err)
	b, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Equal(t, payload, b)
	require.NoError(t, store.ReleaseRun(run))
	require.Empty(t, service.WorkSessionFiles(owner, run, input))
	_, err = service.OpenWorkSessionFile(owner, run, input, files[0].ID)
	require.Error(t, err)
}

func TestWorkSessionLaunchRejectsMissingAndDelegatedAuthority(t *testing.T) {
	version := int64(1)
	svc := &Service{}
	user := uuid.New()
	req := WorkSessionLaunch{SessionID: uuid.New(), AgentID: uuid.New(), OwnerID: user, Root: "session", Text: "text", Key: "key", OwnerEpoch: 1}
	for _, principal := range []*auth.AuthPrincipal{
		nil,
		{UserID: user, AuthMethod: auth.AuthMethodJWT},
		{UserID: user, Source: auth.SourceRuntimeProxy, AuthMethod: auth.AuthMethodJWT, UserStatusVerified: true, JWTTokenVersion: &version},
		{UserID: user, Source: auth.SourceUserToken, AuthMethod: auth.AuthMethodUserToken, UserStatusVerified: true, JWTTokenVersion: &version},
		{UserID: uuid.New(), Source: auth.SourceWeb, AuthMethod: auth.AuthMethodJWT, UserStatusVerified: true, JWTTokenVersion: &version},
	} {
		_, dispatch, err := svc.CreateWorkSessionRun(context.Background(), nil, principal, req)
		require.Error(t, err)
		require.Nil(t, dispatch)
	}
}
