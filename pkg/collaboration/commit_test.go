package collaboration

import (
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/stretchr/testify/require"
)

func TestWorkCommitPrecedesFileBytesAndSideEffects(t *testing.T) {
	f := fixtureWork(t)
	h := NewHandler(f.p, f.cfg, nil)
	for _, outcome := range []string{"rollback", "failed-commit", "rejection", "success"} {
		t.Run(outcome, func(t *testing.T) {
			rec := httptest.NewRecorder()
			ec := f.api.NewContext(httptest.NewRequest("GET", "/download", nil), rec)
			c := &command{ctx: t.Context(), http: ec, actor: f.users["a"], cfg: f.cfg, realm: "work", kind: "/download", pool: f.p}
			called := 0
			entry := binaryEndpoint{handle: func(c *command) error {
				c.afterCommit(func() { called++ })
				c.http.Response().Header().Set("Content-Disposition", "attachment; filename=private")
				require.NoError(t, c.http.Blob(200, "application/octet-stream", []byte("only after commit")))
				require.Empty(t, rec.Body.String())
				switch outcome {
				case "rollback":
					return errors.New("cancelled")
				case "failed-commit":
					_, err := c.tx.Exec(t.Context(), "SELECT 1/0")
					require.Error(t, err)
				case "rejection":
					c.commitError = true
					return fail(409, "rejected")
				}
				return nil
			}}
			_, err := h.transact(c, endpoint{fn: entry.run})
			if outcome == "success" {
				require.NoError(t, err)
				require.Equal(t, 1, called)
				require.Equal(t, "only after commit", rec.Body.String())
				require.Equal(t, "application/octet-stream", rec.Header().Get(echo.HeaderContentType))
			} else {
				require.Error(t, err)
				require.Zero(t, called)
				require.Empty(t, rec.Body.String())
				require.Empty(t, rec.Header().Get("Content-Disposition"))
			}
		})
	}
}

func TestWorkExactShapeRemainsPartOfTicketBinding(t *testing.T) {
	f := fixtureWork(t)
	ticket, issue := f.ticket("a", "item.create", M{}, "", M{"create_id": nil, "draft": workTestDraft()})
	key := str(ticket, "key")
	for _, body := range []M{{"draft": workTestDraft()}, {"create_id": nil, "draft": workTestDraft(), "extra": false}} {
		issue["input"] = body
		f.send("a", "POST", "/operations", issue, "", "", 409)
	}
	valid := M{"create_id": ticket["create_id"], "draft": workTestDraft()}
	bad := M{"create_id": ticket["create_id"], "draft": workTestDraft(), "extra": false}
	f.send("a", "POST", "/items", bad, key, "", 409)
	f.send("a", "POST", "/items", valid, key, "", 201)
	f.send("a", "POST", "/items", bad, key, "", 409)
	require.True(t, f.send("a", "POST", "/items", valid, key, "", 200)["replayed"].(bool))
}
