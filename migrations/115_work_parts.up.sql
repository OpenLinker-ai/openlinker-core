BEGIN;
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';
SET LOCAL search_path = pg_catalog, public;

CREATE TABLE public.work_parts (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL REFERENCES public.work_items(id) ON DELETE CASCADE,
    position bigint NOT NULL CHECK (position BETWEEN 1 AND 10),
    required boolean NOT NULL,
    criterion_ids jsonb NOT NULL CHECK (jsonb_typeof(criterion_ids)='array' AND jsonb_array_length(criterion_ids) BETWEEN 1 AND 20),
    requirement text NOT NULL CHECK (char_length(requirement) BETWEEN 1 AND 1000 AND btrim(requirement)<>''),
    generation bigint NOT NULL DEFAULT 1 CHECK (generation>0),
    UNIQUE(item_id,position),
    UNIQUE(item_id,id),
    UNIQUE(item_id,id,generation)
);

CREATE TABLE public.part_children (
    child_id uuid PRIMARY KEY REFERENCES public.work_items(id) ON DELETE CASCADE,
    generation bigint NOT NULL CHECK (generation>0),
    link_revision bigint NOT NULL DEFAULT 1 CHECK (link_revision>0),
    state text NOT NULL CHECK (state IN ('linked','detached','standalone')),
    purpose text NOT NULL CHECK (char_length(purpose) BETWEEN 1 AND 1000 AND btrim(purpose)<>''),
    purpose_ref uuid NOT NULL DEFAULT gen_random_uuid(),
    confirmed_term uuid,
    confirmation_ref text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(child_id,generation),
    FOREIGN KEY(child_id,confirmed_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    CHECK ((confirmed_term IS NULL)=(confirmation_ref IS NULL)),
    CHECK (confirmed_term IS NULL OR state='standalone')
);

CREATE TABLE public.part_links (
    parent_id uuid NOT NULL,
    part_id uuid NOT NULL,
    generation bigint NOT NULL CHECK (generation>0),
    coordinator_term uuid NOT NULL,
    child_id uuid NOT NULL UNIQUE,
    incarnation bigint NOT NULL CHECK (incarnation>0),
    invite_epoch bigint NOT NULL CHECK (invite_epoch>0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(parent_id,part_id),
    UNIQUE(parent_id,part_id,generation,child_id),
    FOREIGN KEY(parent_id,part_id,generation) REFERENCES public.work_parts(item_id,id,generation) ON DELETE CASCADE,
    FOREIGN KEY(parent_id,coordinator_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(child_id,generation) REFERENCES public.part_children(child_id,generation) ON DELETE CASCADE,
    CHECK(parent_id<>child_id)
);
CREATE INDEX part_links_coordinator ON public.part_links(coordinator_term);

CREATE FUNCTION public.part_check_link() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
BEGIN
    IF TG_OP<>'INSERT' OR EXISTS (SELECT 1 FROM public.part_children WHERE child_id=NEW.parent_id)
       OR EXISTS (SELECT 1 FROM public.work_parts WHERE item_id=NEW.child_id)
       OR EXISTS (SELECT 1 FROM public.work_creations WHERE item_id=NEW.child_id)
       OR NOT EXISTS (
           SELECT 1 FROM public.work_terms l
           JOIN public.work_items p ON p.id=l.item_id AND p.state='working' AND p.frozen_at IS NULL
           JOIN public.work_items i ON i.id=NEW.child_id AND i.owner_id=l.user_id AND i.state='open'
           JOIN public.part_children ch ON ch.child_id=i.id AND ch.state='linked' AND ch.link_revision=1
           JOIN public.work_terms o ON o.item_id=i.id AND o.slot='O' AND o.ended_at IS NULL
           JOIN public.work_terms r ON r.item_id=i.id AND r.slot='R1' AND r.ended_at IS NULL
           WHERE l.item_id=NEW.parent_id AND l.id=NEW.coordinator_term AND l.slot='L' AND l.ended_at IS NULL
             AND (l.user_id,l.epoch)=(o.user_id,o.epoch) AND (l.user_id,l.epoch)=(r.user_id,r.epoch)
             AND i.mode='request' AND i.policy='assignable' AND i.review_mode='single' AND i.reviewer_count=1
       ) THEN
        RAISE EXCEPTION 'invalid child or coordinator' USING ERRCODE='23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER part_check_link BEFORE INSERT OR UPDATE ON public.part_links
FOR EACH ROW EXECUTE FUNCTION public.part_check_link();

CREATE TABLE public.part_candidates (
    child_id uuid NOT NULL,
    delivery_id uuid PRIMARY KEY,
    generation bigint NOT NULL CHECK(generation>0),
    author_term uuid NOT NULL,
    author_epoch bigint NOT NULL CHECK(author_epoch>0),
    ranges jsonb NOT NULL CHECK(jsonb_typeof(ranges)='array' AND jsonb_array_length(ranges)>0),
    text_ref text NOT NULL CHECK(text_ref<>''),
    UNIQUE(child_id,delivery_id),
    FOREIGN KEY(child_id,generation) REFERENCES public.part_children(child_id,generation) ON DELETE CASCADE,
    FOREIGN KEY(child_id,delivery_id) REFERENCES public.work_deliveries(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(child_id,author_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(delivery_id,author_term) REFERENCES public.work_recipients(delivery_id,term_id) ON DELETE CASCADE
);
CREATE INDEX part_candidates_term ON public.part_candidates(author_term);

CREATE TABLE public.assembly_drafts (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL,
    coordinator_term uuid NOT NULL,
    target_version bigint NOT NULL CHECK(target_version>0),
    version bigint NOT NULL DEFAULT 1 CHECK(version>0),
    content_rev bigint NOT NULL DEFAULT 1 CHECK(content_rev BETWEEN 1 AND version),
    state text NOT NULL CHECK(state IN ('editing','collecting','abandoned','invalidated','expired','consumed')),
    draft jsonb,
    content_ref text,
    recipient_ref text,
    created_at timestamptz NOT NULL,
    edited_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    closed_at timestamptz,
    UNIQUE(item_id,id),
    FOREIGN KEY(item_id,coordinator_term) REFERENCES public.work_terms(item_id,id) ON DELETE CASCADE,
    CHECK(created_at<=edited_at AND expires_at>created_at AND expires_at<=created_at+interval '720 hours'),
    CHECK ((state IN ('editing','collecting'))=(closed_at IS NULL)),
    CHECK ((draft IS NOT NULL)=(closed_at IS NULL) AND (content_ref IS NOT NULL)=(closed_at IS NULL) AND (recipient_ref IS NOT NULL)=(closed_at IS NULL)),
    CHECK(draft IS NULL OR jsonb_typeof(draft)='object')
);
CREATE UNIQUE INDEX assembly_drafts_one_target ON public.assembly_drafts(item_id,target_version) WHERE closed_at IS NULL;
CREATE INDEX assembly_drafts_expiry ON public.assembly_drafts(expires_at,id) WHERE closed_at IS NULL;
CREATE INDEX assembly_drafts_coordinator ON public.assembly_drafts(coordinator_term) WHERE closed_at IS NULL;

CREATE TABLE public.assembly_selections (
    item_id uuid NOT NULL,
    draft_id uuid NOT NULL,
    part_id uuid NOT NULL,
    generation bigint NOT NULL,
    child_id uuid NOT NULL,
    delivery_id uuid NOT NULL,
    ordinal bigint NOT NULL CHECK(ordinal BETWEEN 1 AND 10),
    purpose text NOT NULL CHECK(char_length(purpose) BETWEEN 1 AND 1000 AND btrim(purpose)<>''),
    ranges jsonb NOT NULL CHECK(jsonb_typeof(ranges)='array' AND jsonb_array_length(ranges)>0),
    PRIMARY KEY(draft_id,part_id),
    UNIQUE(draft_id,ordinal),
    UNIQUE(draft_id,delivery_id),
    FOREIGN KEY(item_id,draft_id) REFERENCES public.assembly_drafts(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,part_id,generation,child_id) REFERENCES public.part_links(parent_id,part_id,generation,child_id) ON DELETE CASCADE,
    FOREIGN KEY(child_id,delivery_id) REFERENCES public.part_candidates(child_id,delivery_id) ON DELETE CASCADE
);
CREATE INDEX assembly_selections_child ON public.assembly_selections(child_id,delivery_id);

CREATE TABLE public.inclusions (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL,
    draft_id uuid NOT NULL,
    part_id uuid NOT NULL,
    content_rev bigint NOT NULL CHECK(content_rev>0),
    author_id uuid NOT NULL,
    author_epoch bigint NOT NULL CHECK(author_epoch>0),
    version bigint NOT NULL DEFAULT 1 CHECK(version>0),
    state text NOT NULL CHECK(state IN ('proposed','agreed','declined','revoked','expired','invalidated','consumed')),
    muted boolean NOT NULL DEFAULT false,
    disclosure_ref text,
    created_at timestamptz NOT NULL,
    agreed_at timestamptz,
    expires_at timestamptz NOT NULL,
    closed_at timestamptz,
    retire_at timestamptz,
    FOREIGN KEY(item_id,draft_id) REFERENCES public.assembly_drafts(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,part_id) REFERENCES public.work_parts(item_id,id) ON DELETE CASCADE,
    CHECK ((state IN ('proposed','agreed'))=(closed_at IS NULL)),
    CHECK ((closed_at IS NULL)=(retire_at IS NULL) AND (closed_at IS NULL)=(disclosure_ref IS NOT NULL)),
    CHECK (agreed_at IS NULL OR agreed_at>=created_at),
    CHECK (state NOT IN ('agreed','revoked','consumed') OR agreed_at IS NOT NULL),
    CHECK (NOT muted OR state IN ('declined','revoked')),
    CHECK (retire_at IS NULL OR retire_at<=closed_at+interval '720 hours'),
    CHECK (expires_at<=coalesce(agreed_at,created_at)+interval '168 hours')
);
CREATE UNIQUE INDEX inclusions_active ON public.inclusions(draft_id,part_id,content_rev) WHERE closed_at IS NULL;
CREATE INDEX inclusions_mine ON public.inclusions(author_id,author_epoch,created_at DESC,id);
CREATE INDEX inclusions_draft ON public.inclusions(draft_id,part_id,created_at DESC,id);
CREATE INDEX inclusions_muted ON public.inclusions(draft_id,author_id,author_epoch) WHERE muted;
CREATE INDEX inclusions_expiry ON public.inclusions(expires_at,id) WHERE closed_at IS NULL;
CREATE INDEX inclusions_retention ON public.inclusions(retire_at,id) WHERE retire_at IS NOT NULL;

CREATE TABLE public.part_delivery_authors (
    item_id uuid NOT NULL,
    delivery_id uuid NOT NULL,
    part_id uuid NOT NULL,
    ordinal bigint NOT NULL CHECK(ordinal BETWEEN 1 AND 10),
    author_key text NOT NULL CHECK(author_key<>''),
    PRIMARY KEY(delivery_id,part_id),
    UNIQUE(delivery_id,ordinal),
    FOREIGN KEY(item_id,delivery_id) REFERENCES public.work_deliveries(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(item_id,part_id) REFERENCES public.work_parts(item_id,id) ON DELETE CASCADE
);

CREATE FUNCTION public.part_check_consumption() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,public AS $$
DECLARE
    d public.work_deliveries;
BEGIN
    SELECT * INTO d FROM public.work_deliveries WHERE id=NEW.delivery_id;
    IF NOT FOUND OR d.summary IS NULL THEN RETURN NULL; END IF;
    IF coalesce(jsonb_array_length(d.contributions),0)<>(SELECT count(*) FROM public.part_delivery_authors WHERE delivery_id=d.id)
       OR EXISTS (
           SELECT 1 FROM public.work_parts p WHERE p.item_id=d.item_id AND p.required
           AND NOT EXISTS(SELECT 1 FROM public.part_delivery_authors a WHERE a.delivery_id=d.id AND a.part_id=p.id)
       ) OR NOT EXISTS (
           SELECT 1 FROM public.assembly_drafts a
           JOIN public.inclusions k ON k.draft_id=a.id AND k.content_rev=a.content_rev
           WHERE a.item_id=d.item_id AND a.target_version=d.version AND a.coordinator_term=d.lead_term
             AND a.state='consumed' AND k.state='consumed' AND k.part_id=NEW.part_id
       ) THEN
        RAISE EXCEPTION 'incomplete part consumption' USING ERRCODE='23514';
    END IF;
    RETURN NULL;
END;
$$;
CREATE CONSTRAINT TRIGGER part_check_consumption AFTER INSERT OR UPDATE ON public.part_delivery_authors
DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.part_check_consumption();

CREATE TABLE public.work_comments (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    item_id uuid NOT NULL,
    delivery_id uuid NOT NULL,
    criterion_id text NOT NULL CHECK(char_length(criterion_id) BETWEEN 1 AND 512),
    reply_to uuid,
    author_term uuid NOT NULL,
    body text NOT NULL CHECK(char_length(body) BETWEEN 1 AND 1000 AND btrim(body)<>''),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    version bigint NOT NULL DEFAULT 1 CHECK(version>0),
    resolved boolean NOT NULL DEFAULT false,
    UNIQUE(delivery_id,id),
    UNIQUE(delivery_id,criterion_id,id),
    FOREIGN KEY(item_id,delivery_id) REFERENCES public.work_deliveries(item_id,id) ON DELETE CASCADE,
    FOREIGN KEY(delivery_id,author_term) REFERENCES public.work_recipients(delivery_id,term_id) ON DELETE CASCADE,
    FOREIGN KEY(delivery_id,criterion_id,reply_to) REFERENCES public.work_comments(delivery_id,criterion_id,id) ON DELETE CASCADE,
    CHECK(reply_to IS NULL OR (reply_to<>id AND NOT resolved AND version=1))
);
CREATE INDEX work_comments_thread ON public.work_comments(delivery_id,created_at,id);
CREATE INDEX work_comments_item ON public.work_comments(item_id);

CREATE TABLE public.work_comment_mentions (
    delivery_id uuid NOT NULL,
    comment_id uuid NOT NULL,
    term_id uuid NOT NULL,
    PRIMARY KEY(comment_id,term_id),
    FOREIGN KEY(delivery_id,comment_id) REFERENCES public.work_comments(delivery_id,id) ON DELETE CASCADE,
    FOREIGN KEY(delivery_id,term_id) REFERENCES public.work_recipients(delivery_id,term_id) ON DELETE CASCADE
);
CREATE INDEX work_comment_mentions_by_term ON public.work_comment_mentions(term_id,delivery_id);
REVOKE ALL ON FUNCTION public.part_check_link(),public.part_check_consumption() FROM PUBLIC;
COMMIT;
