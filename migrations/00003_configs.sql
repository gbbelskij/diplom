-- +goose Up
CREATE TABLE configs (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    namespace_id    bigint      NOT NULL REFERENCES namespaces (id),
    key             text        NOT NULL,
    kind            text        NOT NULL DEFAULT 'json',
    current_version bigint      NOT NULL,
    schema_id       bigint,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    deleted_at      timestamptz,
    CONSTRAINT configs_namespace_id_key_key UNIQUE (namespace_id, key),
    CONSTRAINT configs_key_format CHECK (key ~ '^[a-z0-9][a-z0-9._-]{0,127}$'),
    CONSTRAINT configs_kind_check CHECK (kind IN ('json', 'feature_flag')),
    CONSTRAINT configs_current_version_positive CHECK (current_version > 0),
    CONSTRAINT configs_flag_without_schema CHECK (kind = 'json' OR schema_id IS NULL),
    CONSTRAINT configs_schema_fk FOREIGN KEY (namespace_id, schema_id) REFERENCES schemas (namespace_id, id)
);

CREATE TABLE config_versions (
    config_id     bigint      NOT NULL REFERENCES configs (id),
    version       bigint      NOT NULL,
    revision      bigint      NOT NULL GENERATED ALWAYS AS IDENTITY,
    change_type   text        NOT NULL,
    content       jsonb,
    content_hash  text,
    author        text        NOT NULL,
    comment       text        NOT NULL DEFAULT '',
    restored_from bigint,
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (config_id, version),
    CONSTRAINT config_versions_revision_key UNIQUE (revision),
    CONSTRAINT config_versions_version_positive CHECK (version > 0),
    CONSTRAINT config_versions_change_type_check CHECK (change_type IN ('created', 'updated', 'rolled_back', 'deleted')),
    CONSTRAINT config_versions_content_presence CHECK ((change_type = 'deleted') = (content IS NULL)),
    CONSTRAINT config_versions_hash_presence CHECK ((content IS NULL) = (content_hash IS NULL)),
    CONSTRAINT config_versions_restore_presence CHECK ((change_type = 'rolled_back') = (restored_from IS NOT NULL)),
    CONSTRAINT config_versions_restore_earlier CHECK (restored_from < version),
    CONSTRAINT config_versions_restored_from_fk FOREIGN KEY (config_id, restored_from) REFERENCES config_versions (config_id, version)
);

ALTER TABLE configs
    ADD CONSTRAINT configs_current_version_fk FOREIGN KEY (id, current_version)
        REFERENCES config_versions (config_id, version)
        DEFERRABLE INITIALLY DEFERRED;

CREATE TRIGGER config_versions_append_only
    BEFORE UPDATE OR DELETE ON config_versions
    FOR EACH ROW EXECUTE FUNCTION forbid_mutation();

-- +goose Down
ALTER TABLE configs DROP CONSTRAINT configs_current_version_fk;
DROP TABLE config_versions;
DROP TABLE configs;
