BEGIN;

SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

CREATE TABLE public.agent_owner_settings (
    agent_id uuid PRIMARY KEY REFERENCES public.agents (id) ON DELETE CASCADE,
    offline_wait_seconds integer NOT NULL DEFAULT 600 CHECK (offline_wait_seconds BETWEEN 60 AND 86400),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE public.notifications (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id uuid NOT NULL REFERENCES public.users (id) ON DELETE CASCADE,
    kind text NOT NULL CHECK (kind ~ '^[a-z][a-z0-9_]{0,62}$'),
    resource_type text NOT NULL CHECK (resource_type ~ '^[a-z][a-z0-9_]{0,62}$'),
    resource_id uuid NOT NULL,
    merge_key text NOT NULL CHECK (char_length(merge_key) BETWEEN 1 AND 200),
    payload jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(payload) = 'object'),
    occurrence_count integer NOT NULL DEFAULT 1 CHECK (occurrence_count >= 1),
    last_occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    read_at timestamptz,
    source_alert_id uuid UNIQUE REFERENCES public.agent_availability_alerts (id) ON DELETE CASCADE,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX notifications_user_recent ON public.notifications (user_id, last_occurred_at DESC, id DESC);
CREATE INDEX notifications_user_unread ON public.notifications (user_id) WHERE read_at IS NULL;
CREATE INDEX notifications_merge_window ON public.notifications (user_id, kind, merge_key, created_at DESC)
    WHERE source_alert_id IS NULL;

CREATE FUNCTION public.notifications_mirror_availability_alert() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    recurrence boolean := TG_OP = 'UPDATE' AND OLD.read_at IS NULL AND NEW.read_at IS NULL;
BEGIN
    INSERT INTO public.notifications AS mirrored (
        user_id, kind, resource_type, resource_id, merge_key, payload,
        occurrence_count, last_occurred_at, read_at, source_alert_id, created_at
    ) VALUES (
        NEW.creator_id,
        'agent_' || NEW.alert_type,
        'agent',
        NEW.agent_id,
        'alert:' || NEW.id::text,
        jsonb_build_object(
            'alert_type', NEW.alert_type,
            'severity', NEW.severity,
            'availability_status', NEW.availability_status,
            'consecutive_failures', NEW.consecutive_failures
        ),
        1,
        CASE WHEN NEW.read_at IS NULL THEN NEW.updated_at ELSE NEW.created_at END,
        NEW.read_at,
        NEW.id,
        NEW.created_at
    )
    ON CONFLICT (source_alert_id) DO UPDATE
    SET read_at = EXCLUDED.read_at,
        occurrence_count = mirrored.occurrence_count + CASE WHEN recurrence THEN 1 ELSE 0 END,
        last_occurred_at = CASE WHEN recurrence THEN EXCLUDED.last_occurred_at ELSE mirrored.last_occurred_at END,
        payload = CASE WHEN recurrence THEN EXCLUDED.payload ELSE mirrored.payload END
    WHERE recurrence OR mirrored.read_at IS DISTINCT FROM EXCLUDED.read_at;
    RETURN NULL;
END;
$$;

CREATE TRIGGER agent_availability_alerts_mirror_notification
    AFTER INSERT OR UPDATE ON public.agent_availability_alerts
    FOR EACH ROW EXECUTE FUNCTION public.notifications_mirror_availability_alert();

INSERT INTO public.notifications (
    user_id, kind, resource_type, resource_id, merge_key, payload,
    occurrence_count, last_occurred_at, read_at, source_alert_id, created_at
)
SELECT alert.creator_id,
       'agent_' || alert.alert_type,
       'agent',
       alert.agent_id,
       'alert:' || alert.id::text,
       jsonb_build_object(
           'alert_type', alert.alert_type,
           'severity', alert.severity,
           'availability_status', alert.availability_status,
           'consecutive_failures', alert.consecutive_failures
       ),
       1,
       CASE WHEN alert.read_at IS NULL THEN alert.updated_at ELSE alert.created_at END,
       alert.read_at,
       alert.id,
       alert.created_at
FROM public.agent_availability_alerts alert
ON CONFLICT (source_alert_id) DO NOTHING;

COMMIT;
