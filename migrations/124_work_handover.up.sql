BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '90s';
SET LOCAL search_path = pg_catalog, public;

CREATE TABLE public.work_handover_fences (
    user_id uuid NOT NULL,
    epoch bigint NOT NULL CHECK (epoch > 0),
    generation bigint NOT NULL DEFAULT 1 CHECK (generation > 0),
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (user_id,epoch)
);
CREATE INDEX work_handover_fences_time ON public.work_handover_fences(changed_at);
LOCK TABLE public.work_terms IN SHARE ROW EXCLUSIVE MODE;
INSERT INTO public.work_handover_fences(user_id,epoch)
SELECT DISTINCT user_id,epoch FROM public.work_terms WHERE ended_at IS NULL;

CREATE FUNCTION public.work_handover_fence_change() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
    IF TG_OP='DELETE' OR (TG_OP='UPDATE' AND (OLD.user_id,OLD.epoch) IS DISTINCT FROM (NEW.user_id,NEW.epoch)) THEN
        INSERT INTO public.work_handover_fences(user_id,epoch) VALUES(OLD.user_id,OLD.epoch)
        ON CONFLICT(user_id,epoch) DO UPDATE SET generation=work_handover_fences.generation+1,changed_at=clock_timestamp();
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    INSERT INTO public.work_handover_fences(user_id,epoch) VALUES(NEW.user_id,NEW.epoch)
    ON CONFLICT(user_id,epoch) DO UPDATE SET generation=work_handover_fences.generation+1,changed_at=clock_timestamp();
    RETURN NEW;
END
$$;
REVOKE ALL ON FUNCTION public.work_handover_fence_change() FROM PUBLIC;
CREATE TRIGGER work_handover_fence_change AFTER INSERT OR UPDATE OR DELETE ON public.work_terms
    FOR EACH ROW EXECUTE FUNCTION public.work_handover_fence_change();

COMMIT;
