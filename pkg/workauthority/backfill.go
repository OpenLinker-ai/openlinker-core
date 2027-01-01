package workauthority

import (
	"context"
	"errors"
	"github.com/jackc/pgx/v5"
)

type beginner interface {
	Begin(context.Context) (pgx.Tx, error)
}

func BackfillAccounts(ctx context.Context, db beginner) error {
	for {
		n := int64(0)
		err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
			if err := CheckWrite(ctx, tx); err != nil {
				return err
			}
			result, err := tx.Exec(ctx, `WITH cohort AS (
 SELECT u.id, u.disabled_at IS NULL AND u.deleted_at IS NULL AS enabled,
 COALESCE(u.id=ANY(m.pilot_users),true) AS pilot
 FROM public.users u CROSS JOIN public.work_mode m
 WHERE m.singleton AND NOT EXISTS (SELECT FROM public.work_accounts a WHERE a.user_id=u.id)
 ORDER BY u.id LIMIT 500 FOR SHARE OF u
 )
 INSERT INTO public.work_accounts(user_id,eligible,pilot,invalidated_at)
 SELECT id,enabled AND pilot,pilot,CASE WHEN enabled AND pilot THEN NULL ELSE clock_timestamp() END
 FROM cohort ON CONFLICT(user_id) DO NOTHING`)
			if err != nil {
				return err
			}
			n = result.RowsAffected()
			if n > 0 {
				return nil
			}
			var mismatch bool
			if err = tx.QueryRow(ctx, `SELECT EXISTS(
 SELECT 1 FROM public.users u LEFT JOIN public.work_accounts a ON a.user_id=u.id
 WHERE a.user_id IS NULL OR a.erased OR a.eligible IS DISTINCT FROM
 (u.disabled_at IS NULL AND u.deleted_at IS NULL AND a.pilot)
 UNION ALL
 SELECT 1 FROM public.work_accounts a WHERE NOT a.erased AND NOT EXISTS (SELECT FROM public.users u WHERE u.id=a.user_id)
 )`).Scan(&mismatch); err != nil {
				return err
			}
			if mismatch {
				return errors.New("work account reconciliation failed")
			}
			var ready bool
			if err = tx.QueryRow(ctx, "SELECT ready FROM public.work_mode WHERE singleton FOR UPDATE").Scan(&ready); err != nil {
				return err
			}
			if !ready {
				_, err = tx.Exec(ctx, "UPDATE public.work_mode SET ready=true WHERE singleton")
			}
			return err
		})
		if err != nil {
			return err
		}
		if n == 0 {
			return nil
		}
	}
}
