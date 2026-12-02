-- +goose Up
CREATE TABLE schemas (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    namespace_id bigint      NOT NULL REFERENCES namespaces (id),
    name         text        NOT NULL,
    version      integer     NOT NULL,
    json_schema  jsonb       NOT NULL,
    author       text        NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT schemas_namespace_name_version_key UNIQUE (namespace_id, name, version),
    CONSTRAINT schemas_namespace_id_id_key UNIQUE (namespace_id, id),
    CONSTRAINT schemas_name_format CHECK (name ~ '^[a-z0-9][a-z0-9._-]{0,127}$'),
    CONSTRAINT schemas_version_positive CHECK (version > 0),
    CONSTRAINT schemas_json_schema_type CHECK (jsonb_typeof(json_schema) IN ('object', 'boolean'))
);

CREATE TRIGGER schemas_append_only
    BEFORE UPDATE OR DELETE ON schemas
    FOR EACH ROW EXECUTE FUNCTION forbid_mutation();

-- +goose Down
DROP TABLE schemas;
