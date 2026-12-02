-- +goose Up
CREATE TABLE audit_log (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    namespace_id bigint      NOT NULL REFERENCES namespaces (id),
    actor        text        NOT NULL,
    action       text        NOT NULL,
    target       text        NOT NULL,
    version      bigint,
    diff         jsonb,
    comment      text        NOT NULL DEFAULT '',
    created_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT audit_log_action_check CHECK (
        action IN ('namespace.create', 'config.put', 'config.rollback', 'config.delete', 'schema.put')
    )
);

CREATE INDEX audit_log_namespace_id_idx ON audit_log (namespace_id, id DESC);
CREATE INDEX audit_log_actor_idx ON audit_log (actor, id DESC);
CREATE INDEX audit_log_created_at_idx ON audit_log USING brin (created_at);

CREATE TRIGGER audit_log_append_only
    BEFORE UPDATE OR DELETE ON audit_log
    FOR EACH ROW EXECUTE FUNCTION forbid_mutation();

-- +goose Down
DROP TABLE audit_log;
