BEGIN;
SET LOCAL lock_timeout='5s';
SET LOCAL statement_timeout='60s';
SET LOCAL search_path=pg_catalog,public;

CREATE TABLE public.work_review_anchors (
    id uuid PRIMARY KEY,
    deployment uuid NOT NULL,
    item_id uuid NOT NULL,
    source_delivery_id uuid NOT NULL,
    comment_id uuid NOT NULL UNIQUE,
    criterion_id text NOT NULL CHECK(char_length(criterion_id) BETWEEN 1 AND 512),
    field text NOT NULL DEFAULT 'evidence' CHECK(field='evidence'),
    source_revision bigint NOT NULL CHECK(source_revision>0),
    basis_comment_rev bigint NOT NULL CHECK(basis_comment_rev>0),
    rule_version text NOT NULL CHECK(rule_version='lf-nfc-u17-v1'),
    acting_term uuid NOT NULL,
    actor_epoch bigint NOT NULL CHECK(actor_epoch>0),
    start_cp integer NOT NULL CHECK(start_cp>=0),
    end_cp integer NOT NULL CHECK(end_cp>start_cp AND end_cp<=2000),
    paragraph_ref text CHECK(char_length(paragraph_ref) BETWEEN 1 AND 128),
    comparison text NOT NULL CHECK(char_length(comparison)=43),
    created_at timestamptz NOT NULL,
    UNIQUE(deployment,item_id,id,source_delivery_id,comment_id,criterion_id),
    FOREIGN KEY(item_id,source_delivery_id) REFERENCES public.work_deliveries(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(source_delivery_id,criterion_id,comment_id) REFERENCES public.work_comments(delivery_id,criterion_id,id) ON DELETE CASCADE,
    FOREIGN KEY(source_delivery_id,acting_term) REFERENCES public.work_recipients(delivery_id,term_id) ON DELETE CASCADE
);
CREATE INDEX work_review_anchors_source ON public.work_review_anchors(item_id,source_delivery_id,criterion_id,created_at,id);
CREATE INDEX work_review_anchors_term ON public.work_review_anchors(acting_term,source_delivery_id);

CREATE TABLE public.work_review_mappings (
    anchor_id uuid NOT NULL,
    deployment uuid NOT NULL,
    item_id uuid NOT NULL,
    comment_id uuid NOT NULL,
    criterion_id text NOT NULL CHECK(char_length(criterion_id) BETWEEN 1 AND 512),
    source_delivery_id uuid NOT NULL,
    target_delivery_id uuid NOT NULL CHECK(target_delivery_id<>source_delivery_id),
    source_revision bigint NOT NULL CHECK(source_revision>0),
    target_revision bigint NOT NULL CHECK(target_revision>source_revision),
    basis_comment_rev bigint NOT NULL CHECK(basis_comment_rev>0),
    rule_version text NOT NULL CHECK(rule_version='lf-nfc-u17-v1'),
    source_comparison text NOT NULL CHECK(char_length(source_comparison)=43),
    target_comparison text NOT NULL CHECK(char_length(target_comparison)=43),
    acting_term uuid NOT NULL,
    actor_epoch bigint NOT NULL CHECK(actor_epoch>0),
    acting_role text NOT NULL CHECK(acting_role IN ('author','lead')),
    mapping_revision bigint NOT NULL CHECK(mapping_revision BETWEEN 1 AND 9007199254740991),
    disposition text NOT NULL CHECK(disposition IN ('placed','removed','unresolved')),
    start_cp integer,
    end_cp integer,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL CHECK(updated_at>=created_at),
    PRIMARY KEY(anchor_id,target_delivery_id),
    UNIQUE(comment_id,source_delivery_id,target_delivery_id),
    CHECK((disposition='placed' AND start_cp IS NOT NULL AND end_cp IS NOT NULL AND start_cp>=0 AND end_cp>start_cp AND end_cp<=2000)
       OR (disposition<>'placed' AND start_cp IS NULL AND end_cp IS NULL)),
    FOREIGN KEY(deployment,item_id,anchor_id,source_delivery_id,comment_id,criterion_id)
        REFERENCES public.work_review_anchors(deployment,item_id,id,source_delivery_id,comment_id,criterion_id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,target_delivery_id) REFERENCES public.work_deliveries(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(target_delivery_id,acting_term) REFERENCES public.work_recipients(delivery_id,term_id) ON DELETE CASCADE
);
CREATE INDEX work_review_mappings_target ON public.work_review_mappings(item_id,target_delivery_id,criterion_id,source_delivery_id);
CREATE INDEX work_review_mappings_term ON public.work_review_mappings(acting_term,target_delivery_id);

CREATE FUNCTION public.work_review_anchor_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='UPDATE' OR NOT EXISTS (
        SELECT FROM public.work_comments c
        JOIN public.work_deliveries d ON d.id=c.delivery_id AND d.item_id=c.item_id
        JOIN public.work_terms t ON t.id=c.author_term AND t.item_id=c.item_id AND t.ended_at IS NULL
        JOIN public.work_accounts a ON a.user_id=t.user_id AND a.epoch=t.epoch AND a.eligible AND a.pilot AND NOT a.erased
        JOIN public.work_items i ON i.id=c.item_id AND i.frozen_at IS NULL AND i.closed_at IS NULL AND i.cleared_at IS NULL
        JOIN public.work_mode w ON w.singleton AND w.deployment=NEW.deployment AND w.ready AND w.verified AND w.mode='on'
        WHERE c.id=NEW.comment_id AND c.item_id=NEW.item_id AND d.id=NEW.source_delivery_id
          AND c.criterion_id=NEW.criterion_id AND c.version=NEW.basis_comment_rev AND NOT c.resolved
          AND c.author_term=NEW.acting_term AND t.epoch=NEW.actor_epoch AND d.version=NEW.source_revision
          AND (i.body_until IS NULL OR i.body_until>NEW.created_at) AND w.extensions->>'parts'='on'
          AND d.findings @> jsonb_build_array(jsonb_build_object('criterion_id',NEW.criterion_id))
    ) THEN
        RAISE EXCEPTION 'invalid or changed review anchor' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER work_review_anchor_guard BEFORE INSERT OR UPDATE ON public.work_review_anchors
FOR EACH ROW EXECUTE FUNCTION public.work_review_anchor_guard();

CREATE FUNCTION public.work_review_mapping_guard() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP='INSERT' AND NEW.mapping_revision<>1 OR TG_OP='UPDATE' AND
        (NEW.mapping_revision<>OLD.mapping_revision+1 OR NEW.updated_at<OLD.updated_at OR
          (NEW.deployment,NEW.item_id,NEW.anchor_id,NEW.comment_id,NEW.criterion_id,NEW.source_delivery_id,
           NEW.target_delivery_id,NEW.created_at) IS DISTINCT FROM
          (OLD.deployment,OLD.item_id,OLD.anchor_id,OLD.comment_id,OLD.criterion_id,OLD.source_delivery_id,
           OLD.target_delivery_id,OLD.created_at)) THEN
        RAISE EXCEPTION 'invalid review mapping revision' USING ERRCODE='23514';
    END IF;
    IF NOT EXISTS (
        SELECT FROM public.work_comments c
        JOIN public.work_deliveries src ON src.id=c.delivery_id AND src.item_id=c.item_id
        JOIN public.work_deliveries dst ON dst.id=NEW.target_delivery_id AND dst.item_id=c.item_id
        JOIN public.work_terms t ON t.id=NEW.acting_term AND t.item_id=c.item_id AND t.ended_at IS NULL
        JOIN public.work_accounts a ON a.user_id=t.user_id AND a.epoch=t.epoch AND a.eligible AND a.pilot AND NOT a.erased
        JOIN public.work_items i ON i.id=c.item_id AND i.frozen_at IS NULL AND i.closed_at IS NULL AND i.cleared_at IS NULL
        JOIN public.work_mode w ON w.singleton AND w.deployment=NEW.deployment AND w.ready AND w.verified AND w.mode='on'
        WHERE c.id=NEW.comment_id AND c.item_id=NEW.item_id AND src.id=NEW.source_delivery_id
          AND c.criterion_id=NEW.criterion_id AND c.version=NEW.basis_comment_rev AND t.epoch=NEW.actor_epoch
          AND src.version=NEW.source_revision AND dst.version=NEW.target_revision AND dst.version>src.version
          AND (i.body_until IS NULL OR i.body_until>NEW.updated_at) AND w.extensions->>'parts'='on'
          AND ((NEW.acting_role='author' AND t.id=c.author_term) OR (NEW.acting_role='lead' AND t.slot='L' AND t.id=dst.lead_term))
          AND EXISTS (SELECT FROM public.work_recipients r JOIN public.work_terms original ON original.id=r.term_id
            WHERE r.delivery_id=src.id AND original.item_id=c.item_id AND original.user_id=t.user_id
              AND original.epoch=t.epoch AND original.ended_at IS NULL)
          AND src.findings @> jsonb_build_array(jsonb_build_object('criterion_id',NEW.criterion_id))
          AND dst.findings @> jsonb_build_array(jsonb_build_object('criterion_id',NEW.criterion_id))
    ) THEN
        RAISE EXCEPTION 'invalid review mapping authority' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER work_review_mapping_guard BEFORE INSERT OR UPDATE ON public.work_review_mappings
FOR EACH ROW EXECUTE FUNCTION public.work_review_mapping_guard();

CREATE FUNCTION public.work_review_clear_locations() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    DELETE FROM public.work_review_mappings WHERE item_id=OLD.item_id AND target_delivery_id=OLD.id;
    DELETE FROM public.work_review_anchors WHERE item_id=OLD.item_id AND source_delivery_id=OLD.id;
    RETURN NULL;
END
$$;
CREATE TRIGGER work_review_clear_locations AFTER UPDATE OF findings ON public.work_deliveries
FOR EACH ROW WHEN (OLD.findings IS NOT NULL AND NEW.findings IS NULL)
EXECUTE FUNCTION public.work_review_clear_locations();
REVOKE ALL ON FUNCTION public.work_review_anchor_guard(),public.work_review_mapping_guard(),
    public.work_review_clear_locations() FROM PUBLIC;
COMMIT;
