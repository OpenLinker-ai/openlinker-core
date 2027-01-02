BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;
LOCK TABLE public.work_device_authority,public.work_device_subscriptions,public.work_device_intents,
    public.work_delivery_queue IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT FROM public.work_device_subscriptions) OR EXISTS (SELECT FROM public.work_device_intents)
        OR EXISTS (SELECT FROM public.work_delivery_queue) OR EXISTS (SELECT FROM public.work_device_authority)
    THEN RAISE EXCEPTION 'device delivery history requires forward migration'; END IF;
END;
$$;
DROP TRIGGER work_device_rotate ON public.work_device_authority;
DROP TRIGGER work_device_control_fence ON public.work_next_control;
DROP TRIGGER work_device_member_fence ON public.work_next_members;
DROP TRIGGER work_device_next_fence ON public.work_next_policies;
DROP TRIGGER work_device_mode_fence ON public.work_mode;
DROP TRIGGER work_device_login_fence ON public.web_login_instances;
DROP TRIGGER work_device_delivery_guard ON public.work_delivery_queue;
DROP TRIGGER work_device_guard ON public.work_device_subscriptions;
DROP FUNCTION public.work_device_rotate(),public.work_device_retire(),
    public.work_device_delivery_guard(),public.work_device_guard();
DROP TABLE public.work_delivery_queue,public.work_device_intents,public.work_device_subscriptions,public.work_device_authority;
DROP INDEX public.work_device_notice_identity;
COMMIT;
