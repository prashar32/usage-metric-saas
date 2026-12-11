-- 0001: database privileges, tenants, API keys, and the key lookup function
-- used by the API.
--
-- Runs as meter_owner (the database owner). The runner wraps this file in a
-- transaction and records it in schema_migrations.

-- Only our two roles may connect, and only they may use the public schema.
-- This lives here rather than in docker/initdb so that every database gets
-- it: the compose database, test databases and installs without docker.
DO $$
BEGIN
    EXECUTE format('REVOKE ALL ON DATABASE %I FROM PUBLIC', current_database());
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO meter_app', current_database());
END
$$;

REVOKE ALL ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public TO meter_app;

CREATE TABLE tenants (
    id         bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name       text        NOT NULL UNIQUE CHECK (length(name) BETWEEN 1 AND 200),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_keys (
    -- Public part of the key: 12 lowercase base32 characters, no underscores.
    id          text        PRIMARY KEY CHECK (id ~ '^[a-z2-7]{12}$'),
    tenant_id   bigint      NOT NULL REFERENCES tenants (id),
    -- sha256 of the secret part. The secret itself is never stored.
    secret_hash bytea       NOT NULL CHECK (octet_length(secret_hash) = 32),
    scopes      text[]      NOT NULL CHECK (
                                cardinality(scopes) > 0
                                AND scopes <@ ARRAY['ingest', 'read']::text[]
                            ),
    created_at  timestamptz NOT NULL DEFAULT now(),
    revoked_at  timestamptz
);
CREATE INDEX api_keys_tenant_id_idx ON api_keys (tenant_id);

-- meter_app gets no privileges on either table. It authenticates only through
-- auth_lookup_key below. (PUBLIC has no table privileges by default; this
-- makes that explicit.)
REVOKE ALL ON TABLE tenants, api_keys FROM PUBLIC;

-- Runs with meter_owner's privileges (SECURITY DEFINER). The search_path is
-- pinned and pg_temp is listed last, so a caller cannot shadow api_keys or an
-- operator with its own objects; the table is also schema-qualified.
CREATE FUNCTION auth_lookup_key(p_key_id text)
RETURNS TABLE (tenant_id bigint, secret_hash bytea, scopes text[])
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
    SELECT k.tenant_id, k.secret_hash, k.scopes
    FROM public.api_keys AS k
    WHERE k.id = p_key_id
      AND k.revoked_at IS NULL
$$;

-- New functions are executable by PUBLIC by default. Allow meter_app only.
REVOKE EXECUTE ON FUNCTION auth_lookup_key(text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION auth_lookup_key(text) TO meter_app;
