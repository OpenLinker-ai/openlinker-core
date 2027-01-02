package collaboration

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func deskTestDatabase(t *testing.T) string {
	t.Helper()
	dsn := os.Getenv("DESK_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("DESK_TEST_DATABASE_URL requires a disposable local PostgreSQL 16 test database")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasSuffix(cfg.ConnConfig.Database, "_test"))
	host := cfg.ConnConfig.Host
	require.True(t, host == "127.0.0.1" || host == "::1" || strings.HasPrefix(host, "/"))
	t.Setenv("INBOX_TEST_DATABASE_URL", dsn)
	t.Setenv("COLLABORATION_TEST_DATABASE_URL", dsn)
	return dsn
}

func TestNextPreferenceLegacyAt23Hours(t *testing.T) {
	f := newInboxFixture(t)
	now := f.c.now
	e := inboxEntry{kind: "prepare", due: now.Add(23 * time.Hour)}
	raw := now.Add(time.Hour).UTC().Format(time.RFC3339Nano)
	until, ok := e.parseSnooze(now, raw)
	require.True(t, ok)
	require.True(t, until.Equal(now.Add(time.Hour)))
	e.snoozeStart, e.snoozeEnd = now, until
	require.True(t, e.snoozed(now.Add(30*time.Minute)))
	f.newOpen(uuid.NewString(), now.Add(23*time.Hour))
	fill := inboxTestAction(t, f.read(inboxActions), "L")
	subject := str(fill, "action_id")
	value := M{"type": "snooze", "action_ref": subject, "value": raw}
	if f.count("SELECT count(*) FROM pg_class WHERE relname='work_preference_policy'") == 1 && f.count("SELECT version FROM work_preference_policy WHERE singleton") == 2 {
		f.c.target, f.c.input, f.c.condition = M{"subject": subject}, value, "P0"
		_, err := inboxSetPreference(f.c)
		require.Error(t, err)
		return
	}
	require.EqualValues(t, 1, f.pref(subject, 0, value)["preference_version"])
	require.EqualValues(t, 1, f.read(inboxActions)["snoozed_actions"])
}

func TestNextPreferenceCutoverAndLegacyVisibilityPG(t *testing.T) {
	if dsn := os.Getenv("DESK_CUTOVER_TEST_DATABASE_URL"); dsn != "" {
		t.Setenv("DESK_TEST_DATABASE_URL", dsn)
	}
	deskTestDatabase(t)
	f := newInboxFixture(t)
	require.Equal(t, 1, f.count("SELECT version FROM work_preference_policy WHERE singleton"), "use DESK_CUTOVER_TEST_DATABASE_URL for a separately migrated database with the initial policy")
	c := f.c
	now := c.now
	id := f.newOpen(uuid.NewString(), now.Add(25*time.Hour))
	lead := workTestUser(t, c.tx)
	f.exec("UPDATE work_items SET state='working',revision=revision+1 WHERE id=$1", id)
	f.exec(`INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq,started_at)
       SELECT id,'L',$2,1,$3,$4,revision,$5 FROM work_items WHERE id=$1`, id, lead, uuid.NewString(), uuid.NewString(), now)
	require.NoError(t, inboxProject(c, id, "offer.accept"))
	for _, binding := range []struct {
		user, kind string
		due        time.Duration
	}{
		{lead, "prepare", 25 * time.Hour}, {f.user, "fill_seat", 23 * time.Hour},
	} {
		f.exec(`UPDATE work_inbox_entries SET snooze_at=$3,snooze_until=$4,snooze_version=7,due_at=$5
         WHERE user_id=$1 AND item_id=$2 AND expires_at IS NULL`, binding.user, id, now, now.Add(2*time.Hour), now.Add(binding.due))
	}
	f.exec("UPDATE work_next_policies SET mode='on' WHERE feature='desk'")
	require.Equal(t, 2, f.count("SELECT version FROM work_preference_policy WHERE singleton"))
	f.exec("UPDATE work_next_policies SET mode='finishing' WHERE feature='desk'")
	require.Equal(t, 2, f.count("SELECT version FROM work_preference_policy WHERE singleton"))
	for _, user := range []string{lead, f.user} {
		c.actor = user
		all := f.read(inboxActions)
		if user == lead {
			require.EqualValues(t, 1, all["snoozed_actions"])
		} else {
			require.EqualValues(t, 0, all["snoozed_actions"])
		}
		c.query.Set("view", "all")
		row := inboxTestAction(t, f.read(inboxActions), map[bool]string{true: "L", false: "R1"}[user == lead])
		c.query.Del("view")
		require.EqualValues(t, 8, row["preference_version"])
		subject := str(row, "action_id")
		c.target = M{"subject": subject}
		view := f.read(inboxGetPreference)
		require.EqualValues(t, 8, view["preference_version"])
		if user == lead {
			require.Equal(t, now.Add(time.Hour).UTC().Format(time.RFC3339Nano), view["value"])
			require.Equal(t, row["snoozed_until"], view["value"])
			require.Equal(t, 1, f.count("SELECT count(*) FROM work_outbox WHERE entry_id=$1 AND level=0 AND run_at=$2", subject, now.Add(time.Hour)))
		} else {
			require.Nil(t, view["value"])
		}
		require.EqualValues(t, 8, f.read(inboxGetPreference)["preference_version"])
		c.kind, c.input, c.condition = "preference.set", M{"action_ref": subject, "type": "snooze", "value": nil}, "P7"
		_, err := inboxSetPreference(c)
		require.EqualError(t, err, "stale_revision")
		if user == lead {
			c.now = now.Add(time.Hour - time.Microsecond)
			require.EqualValues(t, 1, f.read(inboxActions)["snoozed_actions"])
			c.now = now.Add(time.Hour)
			require.EqualValues(t, 0, f.read(inboxActions)["snoozed_actions"])
			c.now = now
		}
	}
}

func TestNextPreferenceLegacyThresholdPG(t *testing.T) {
	deskTestDatabase(t)
	f := newInboxFixture(t)
	f.exec("UPDATE work_preference_policy SET version=2 WHERE singleton AND version=1")
	now := f.c.now
	for _, n := range []int{-1, 0, 1} {
		id := f.newOpen(uuid.NewString(), now.Add(24*time.Hour+time.Duration(n)*time.Microsecond))
		lead := workTestUser(t, f.c.tx)
		f.exec("UPDATE work_items SET state='working',revision=revision+1 WHERE id=$1", id)
		f.exec(`INSERT INTO work_terms(item_id,slot,user_id,epoch,term_code,person_ref,from_seq,started_at)
        SELECT id,'L',$2,1,$3,$4,revision,$5 FROM work_items WHERE id=$1`, id, lead, uuid.NewString(), uuid.NewString(), now)
		require.NoError(t, inboxProject(f.c, id, "offer.accept"))
		f.c.actor = lead
		row := inboxTestAction(t, f.read(inboxActions), "L")
		target := str(row, "action_id")
		f.c.target, f.c.condition = M{"subject": target}, "P0"
		f.c.input = M{"type": "snooze", "action_ref": target, "value": now.Add(time.Hour).UTC().Format(time.RFC3339Nano)}
		err := inboxPreferenceGuard(f.c, nil)
		if n == 1 {
			require.NoError(t, err)
		} else {
			require.EqualError(t, err, "invalid_snooze")
		}
		f.c.actor = f.user
	}
	require.Equal(t, 3, f.count("SELECT count(*) FROM work_inbox_entries WHERE user_id=$1 AND kind='fill_seat'", f.user))
	for i, raw := range []string{"not-a-date", now.UTC().Format(time.RFC3339Nano), now.Add(169 * time.Hour).UTC().Format(time.RFC3339Nano), now.Add(time.Hour).UTC().Format(time.RFC3339Nano)} {
		fill := inboxTestAction(t, f.read(inboxActions), "R1")
		target := str(fill, "action_id")
		f.c.target = M{"subject": target}
		f.c.input = M{"type": "snooze", "action_ref": target, "value": raw}
		require.EqualError(t, inboxPreferenceGuard(f.c, nil), "invalid_snooze", fmt.Sprint(i))
	}
}
