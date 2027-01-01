package collaboration

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"
)

func TestNextDeviceDatabaseFences(t *testing.T) {
	dsn := os.Getenv("WORK_DEVICE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires an isolated WORK_DEVICE_TEST_DATABASE_URL")
	}
	pg, err := pgxpool.ParseConfig(dsn)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(pg.ConnConfig.Host, "/") || pg.ConnConfig.Host == "127.0.0.1" || pg.ConnConfig.Host == "::1")
	require.Contains(t, pg.ConnConfig.Database, "device")
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	defer pool.Close()
	for _, event := range []string{"login", "all", "epoch", "restore", "incarnation", "push", "desk", "pilot", "notices", "mode", "cancel", "erase"} {
		t.Run(event, func(t *testing.T) {
			tx, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer tx.Rollback(context.Background())
			execute := func(sql string, args ...any) {
				t.Helper()
				_, err := tx.Exec(ctx, sql, args...)
				require.NoError(t, err)
			}
			reject := func(sql string, args ...any) {
				t.Helper()
				sub, err := tx.Begin(ctx)
				require.NoError(t, err)
				defer sub.Rollback(ctx)
				_, err = sub.Exec(ctx, sql, args...)
				require.Error(t, err)
			}
			count := func(sql string, args ...any) int {
				t.Helper()
				var n int
				require.NoError(t, tx.QueryRow(ctx, sql, args...).Scan(&n))
				return n
			}
			user, login, device := uuid.NewString(), uuid.NewString(), uuid.NewString()
			execute("UPDATE work_mode SET mode='on',verified=true,ready=true,notices_enabled=true WHERE singleton")
			execute("UPDATE work_next_control SET initialized=true,all_users=true WHERE singleton")
			execute("UPDATE work_next_policies SET mode='on' WHERE feature IN ('desk','push')")
			execute("INSERT INTO users(id,email,display_name,password_hash) VALUES($1,$2,'synthetic','fixture')", user, user+"@example.invalid")
			execute(`INSERT INTO web_login_instances(login_ref,user_id,user_epoch,token_version,deployment,incarnation,site,issued_at,absolute_end)
              SELECT $1,u.id,a.epoch,u.token_version,m.deployment,m.incarnation,'https://test.example.invalid',now(),now()+interval '2 hours'
              FROM users u JOIN work_accounts a ON a.user_id=u.id CROSS JOIN work_mode m WHERE u.id=$2`, login, user)
			insert := `INSERT INTO work_device_subscriptions(device_id,login_ref,user_id,user_epoch,login_generation,token_version,deployment,incarnation,site,
                credential_generation,key_digest,consent_digest,endpoint_digest,credentials,created_at,expires_at)
                SELECT $1,login_ref,user_id,user_epoch,generation,token_version,deployment,incarnation,$3,
                    1,repeat('k',43),$4,$5,decode(repeat('00',96),'hex'),now(),now()+$6::integer*interval '1 hour'
                FROM web_login_instances WHERE login_ref=$2`
			site := "https://test.example.invalid"
			execute(insert, device, login, site, strings.Repeat("c", 43), strings.Repeat("e", 43), 1)
			reject(insert, uuid.NewString(), login, site, strings.Repeat("f", 43), strings.Repeat("e", 43), 1)
			reject(insert, uuid.NewString(), login, site, strings.Repeat("c", 43), strings.Repeat("g", 43), 1)
			reject(insert, uuid.NewString(), login, site, strings.Repeat("a", 43), strings.Repeat("b", 43), 3)
			reject(insert, uuid.NewString(), login, "https://other.example.invalid", strings.Repeat("a", 43), strings.Repeat("b", 43), 1)
			reject("UPDATE work_device_subscriptions SET login_generation=login_generation+1 WHERE device_id=$1", device)
			for stage, state := range []string{"queued", "leased", "sending"} {
				notice := uuid.NewString()
				execute(`INSERT INTO work_next_notices(notice_ref,user_id,epoch,action_ref,stage,channel,created_at,expires_at)
                    VALUES($1,$2,1,gen_random_uuid(),$3,'inbox',now(),now()+interval '12 hours')`, notice, user, stage)
				execute(`INSERT INTO work_device_intents(notice_ref,user_id,user_epoch,action_ref,stage,created_at)
                    SELECT notice_ref,user_id,epoch,action_ref,stage,created_at FROM work_next_notices WHERE notice_ref=$1`, notice)
				execute(`INSERT INTO work_delivery_queue(notice_ref,device_id,subscription_version,created_at,next_at,not_after)
                    VALUES($1,$2,1,clock_timestamp(),clock_timestamp(),now()+interval '30 minutes')`, notice, device)
				if state != "queued" {
					execute(`UPDATE work_delivery_queue SET state='leased',lease_until=clock_timestamp()+interval '1 minute',lease_epoch=1 WHERE notice_ref=$1`, notice)
				}
				if state == "sending" {
					execute(`UPDATE work_delivery_queue SET state='sending',released_at=statement_timestamp(),last_attempt_at=statement_timestamp(),attempts=1,
                        locator_digest=repeat('l',43),locator_until=statement_timestamp()+interval '5 minutes' WHERE notice_ref=$1`, notice)
					require.Equal(t, 1, count("SELECT count(*) FROM work_delivery_queue WHERE notice_ref=$1 AND released_at=last_attempt_at AND locator_until=released_at+interval '5 minutes'", notice))
					reject("UPDATE work_delivery_queue SET locator_until=locator_until+interval '1 microsecond' WHERE notice_ref=$1", notice)
				}
			}
			switch event {
			case "login":
				execute("UPDATE web_login_instances SET state='revoked',revoked_at=clock_timestamp() WHERE login_ref=$1", login)
			case "all":
				execute("UPDATE users SET token_version=token_version+1 WHERE id=$1", user)
			case "epoch":
				execute("UPDATE work_accounts SET pilot=false,eligible=false WHERE user_id=$1", user)
			case "restore":
				execute("UPDATE work_mode SET verified=false WHERE singleton")
			case "incarnation":
				execute("UPDATE work_mode SET incarnation=incarnation+1 WHERE singleton")
			case "push", "desk":
				execute("UPDATE work_next_policies SET mode='disabled' WHERE feature=$1", event)
			case "pilot":
				execute("INSERT INTO work_next_members(user_id,enabled) VALUES($1,false)", user)
			case "notices":
				execute("UPDATE work_mode SET notices_enabled=false WHERE singleton")
			case "mode":
				execute("UPDATE work_mode SET mode='drain' WHERE singleton")
			case "cancel":
				execute("UPDATE work_device_subscriptions SET state='disabled',revision=revision+1,disabled_at=clock_timestamp() WHERE device_id=$1", device)
			case "erase":
				execute("DELETE FROM users WHERE id=$1", user)
			}
			require.Zero(t, count("SELECT count(*) FROM work_device_subscriptions WHERE device_id=$1 AND (state='active' OR credentials IS NOT NULL OR endpoint_digest IS NOT NULL)", device))
			require.Zero(t, count("SELECT count(*) FROM work_delivery_queue WHERE device_id=$1 AND (state IN ('queued','leased','sending') OR lease_until IS NOT NULL OR locator_digest IS NOT NULL)", device))
			if event != "erase" {
				require.Equal(t, 2, count("SELECT count(*) FROM work_delivery_queue WHERE device_id=$1 AND state='suppressed' AND completed_at IS NOT NULL", device))
				require.Equal(t, 1, count("SELECT count(*) FROM work_delivery_queue WHERE device_id=$1 AND state='unknown' AND completed_at IS NOT NULL", device))
				reject("UPDATE work_delivery_queue SET state='queued',completed_at=NULL WHERE device_id=$1", device)
				reject("UPDATE work_device_subscriptions SET state='active',revision=revision+1,disabled_at=NULL WHERE device_id=$1", device)
			}
		})
	}
}
