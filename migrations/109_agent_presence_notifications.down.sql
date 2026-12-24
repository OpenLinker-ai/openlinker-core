BEGIN;

SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

LOCK TABLE public.agent_availability_alerts, public.notifications, public.agent_owner_settings IN ACCESS EXCLUSIVE MODE;

DO $$
BEGIN
  IF EXISTS (SELECT 1 FROM public.agent_owner_settings) THEN
    RAISE EXCEPTION 'agent owner settings exist; refusing to drop them';
  END IF;
  IF EXISTS (SELECT 1 FROM public.notifications WHERE source_alert_id IS NULL) THEN
    RAISE EXCEPTION 'notifications exist that are not derived from availability alerts; refusing to drop them';
  END IF;
END $$;

DROP TRIGGER agent_availability_alerts_mirror_notification ON public.agent_availability_alerts;
DROP FUNCTION public.notifications_mirror_availability_alert();
DROP TABLE public.notifications;
DROP TABLE public.agent_owner_settings;

COMMIT;
