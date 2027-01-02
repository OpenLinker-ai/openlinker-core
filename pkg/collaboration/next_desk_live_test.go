package collaboration

import (
	"bytes"
	"context"
	"github.com/stretchr/testify/require"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"testing"
	"time"
)

func TestNextDeskWebProxyJourney(t *testing.T) {
	if os.Getenv("DESK_WEB_LIVE") != "1" {
		t.Skip("requires both Web workspaces and DESK_TEST_DATABASE_URL")
	}
	for _, site := range []string{"openlinker-web", "openlinker-core-web"} {
		t.Run(site, func(t *testing.T) {
			d := newDeskProbe(t)
			now := time.Now().UTC().Truncate(time.Microsecond)
			item, _, row := d.preparation(now.Add(25 * time.Hour))
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			cmd := exec.CommandContext(ctx, "node", "scripts/collaboration-next-workbench-live.mjs")
			cmd.Dir = filepath.Join("..", "..", "..", site)
			cmd.Env = []string{"OL_COLLABORATION_WEB_DISPOSABLE=yes", "PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "TMPDIR=" + os.Getenv("TMPDIR"), "NODE_DISABLE_COMPILE_CACHE=1", "TZ=Asia/Singapore"}
			cmd.Stdin = bytes.NewReader(canonical(M{"core": d.servers[0].URL, "site": "https://desk.example.test", "account": d.users["b"], "jwt": d.tokens["b"], "item": item, "ref": row["action_ref"]}))
			out, err := cmd.Output()
			if regexp.MustCompile("^(ok|failed) [a-z0-9, ]{1,250}\\n$").Match(out) {
				t.Log(string(out))
			}
			require.NoError(t, err)
			require.Contains(t, string(out), "ok ")
			require.Equal(t, 1, d.count("SELECT count(*) FROM work_inbox_entries WHERE user_id=$1 AND item_id=$2 AND kind='prepare' AND snooze_version=2 AND snooze_until IS NULL", d.users["b"], item))
			require.Equal(t, 2, d.count("SELECT count(*) FROM work_next_operations WHERE user_id=$1 AND kind IN ('desk.snooze','desk.resume') AND state='committed'", d.users["b"]))
		})
	}
}
