-- ============================================================================
-- Personalized Telegram News Bot — Supabase (PostgreSQL) Schema & RLS Script
-- ============================================================================
-- Run this entire script in the Supabase Dashboard -> SQL Editor.
-- Designed for minimal egress: server-side RPCs return only the exact rows
-- and columns needed, and all writes work with `Prefer: return=minimal`.
-- ============================================================================

-- 1. Schema version tracking
CREATE TABLE IF NOT EXISTS public.schema_version (
    version INTEGER PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO public.schema_version (version, applied_at)
VALUES (1, NOW())
ON CONFLICT (version) DO NOTHING;

-- 2. Users
CREATE TABLE IF NOT EXISTS public.users (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    telegram_id BIGINT UNIQUE NOT NULL,
    username TEXT,
    first_name TEXT,
    language TEXT NOT NULL DEFAULT 'en',
    timezone TEXT NOT NULL DEFAULT 'Asia/Kolkata',
    active BOOLEAN NOT NULL DEFAULT TRUE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 3. User preferences
CREATE TABLE IF NOT EXISTS public.user_preferences (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    telegram_id BIGINT UNIQUE NOT NULL
        REFERENCES public.users(telegram_id) ON DELETE CASCADE,
    categories JSONB NOT NULL DEFAULT '[]'::jsonb,
    countries JSONB NOT NULL DEFAULT '[]'::jsonb,
    languages JSONB NOT NULL DEFAULT '["en"]'::jsonb,
    delivery_frequency TEXT NOT NULL DEFAULT 'morning_0800',
    delivery_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    last_delivery_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 4. Articles (stored once, deduped by guid or normalized_url)
CREATE TABLE IF NOT EXISTS public.articles (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    article_guid TEXT UNIQUE NOT NULL,
    normalized_url TEXT UNIQUE NOT NULL,
    title TEXT NOT NULL,
    article_url TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    publisher_name TEXT NOT NULL DEFAULT '',
    publisher_url TEXT NOT NULL DEFAULT '',
    published_at TIMESTAMPTZ,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 5. Article tags (one article can belong to multiple feeds)
CREATE TABLE IF NOT EXISTS public.article_tags (
    article_id BIGINT NOT NULL
        REFERENCES public.articles(id) ON DELETE CASCADE,
    category TEXT NOT NULL,
    country TEXT NOT NULL,
    language TEXT NOT NULL DEFAULT 'en',
    PRIMARY KEY (article_id, category, country)
);

-- 6. Delivery history (prevents duplicate sends per user)
CREATE TABLE IF NOT EXISTS public.delivery_history (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    telegram_id BIGINT NOT NULL,
    article_id BIGINT NOT NULL
        REFERENCES public.articles(id) ON DELETE CASCADE,
    sent_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    delivery_status TEXT NOT NULL DEFAULT 'sent',
    UNIQUE (telegram_id, article_id)
);

-- ============================================================================
-- Indexes
-- ============================================================================
CREATE INDEX IF NOT EXISTS idx_article_tags_cat_country
    ON public.article_tags (category, country);

CREATE INDEX IF NOT EXISTS idx_articles_published_at
    ON public.articles (published_at DESC);

CREATE INDEX IF NOT EXISTS idx_delivery_history_telegram_id
    ON public.delivery_history (telegram_id);

CREATE INDEX IF NOT EXISTS idx_delivery_history_sent_at
    ON public.delivery_history (sent_at);

CREATE INDEX IF NOT EXISTS idx_users_active
    ON public.users (active) WHERE active = TRUE;

-- ============================================================================
-- Row Level Security (RLS)
-- ============================================================================
-- The bot runs server-side using SUPABASE_SERVICE_ROLE_KEY, which bypasses RLS.
-- Enabling RLS with NO public policies blocks all direct anon/authenticated
-- client access so user data stays private.

ALTER TABLE public.schema_version ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.users ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.user_preferences ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.articles ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.article_tags ENABLE ROW LEVEL SECURITY;
ALTER TABLE public.delivery_history ENABLE ROW LEVEL SECURITY;

-- Explicit deny-all policies for anon & authenticated roles
REVOKE ALL ON public.schema_version FROM anon, authenticated;
REVOKE ALL ON public.users FROM anon, authenticated;
REVOKE ALL ON public.user_preferences FROM anon, authenticated;
REVOKE ALL ON public.articles FROM anon, authenticated;
REVOKE ALL ON public.article_tags FROM anon, authenticated;
REVOKE ALL ON public.delivery_history FROM anon, authenticated;

-- Service role full access (explicit for clarity; service_role bypasses RLS)
DO $$
DECLARE
    tbl TEXT;
BEGIN
    FOREACH tbl IN ARRAY ARRAY[
        'schema_version',
        'users',
        'user_preferences',
        'articles',
        'article_tags',
        'delivery_history'
    ] LOOP
        EXECUTE format(
            'DROP POLICY IF EXISTS service_role_all ON public.%I;',
            tbl
        );
        EXECUTE format(
            'CREATE POLICY service_role_all ON public.%I
             FOR ALL TO service_role USING (true) WITH CHECK (true);',
            tbl
        );
    END LOOP;
END $$;

-- ============================================================================
-- Low-egress RPC functions (filtering happens inside Postgres)
-- ============================================================================

CREATE OR REPLACE FUNCTION public.get_unsent_articles_for_user(
    p_telegram_id BIGINT,
    p_categories TEXT[],
    p_countries TEXT[],
    p_limit INTEGER DEFAULT 5
)
RETURNS TABLE (
    id BIGINT,
    normalized_url TEXT,
    title TEXT,
    article_url TEXT,
    description TEXT,
    publisher_name TEXT,
    publisher_url TEXT,
    published_at TIMESTAMPTZ,
    matched_category TEXT
)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public
AS $$
    SELECT
        a.id,
        a.normalized_url,
        a.title,
        a.article_url,
        a.description,
        a.publisher_name,
        a.publisher_url,
        a.published_at,
        MIN(t.category) AS matched_category
    FROM public.articles a
    JOIN public.article_tags t ON t.article_id = a.id
    LEFT JOIN public.delivery_history d
        ON d.article_id = a.id AND d.telegram_id = p_telegram_id
    WHERE d.id IS NULL
      AND t.category = ANY(p_categories)
      AND t.country = ANY(p_countries)
    GROUP BY a.id, a.normalized_url
    ORDER BY COALESCE(a.published_at, a.fetched_at) DESC
    LIMIT p_limit;
$$;

CREATE OR REPLACE FUNCTION public.cleanup_old_data(
    p_retention_days INTEGER DEFAULT 7
)
RETURNS TABLE (
    deleted_articles INTEGER,
    deleted_history INTEGER
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = public
AS $$
DECLARE
    v_cutoff TIMESTAMPTZ := NOW() - make_interval(days => p_retention_days);
    v_deleted_articles INTEGER := 0;
    v_deleted_history INTEGER := 0;
BEGIN
    DELETE FROM public.articles
    WHERE COALESCE(published_at, fetched_at) < v_cutoff;
    GET DIAGNOSTICS v_deleted_articles = ROW_COUNT;

    DELETE FROM public.delivery_history
    WHERE sent_at < v_cutoff;
    GET DIAGNOSTICS v_deleted_history = ROW_COUNT;

    RETURN QUERY SELECT v_deleted_articles, v_deleted_history;
END $$;

REVOKE EXECUTE ON FUNCTION public.get_unsent_articles_for_user(BIGINT, TEXT[], TEXT[], INTEGER) FROM anon, authenticated;
REVOKE EXECUTE ON FUNCTION public.cleanup_old_data(INTEGER) FROM anon, authenticated;
GRANT EXECUTE ON FUNCTION public.get_unsent_articles_for_user(BIGINT, TEXT[], TEXT[], INTEGER) TO service_role;
GRANT EXECUTE ON FUNCTION public.cleanup_old_data(INTEGER) TO service_role;
