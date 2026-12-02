-- +goose Up
-- +goose StatementBegin
CREATE FUNCTION forbid_mutation() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '% is append-only: % is not allowed', TG_TABLE_NAME, TG_OP
        USING ERRCODE = 'restrict_violation';
END;
$$;
-- +goose StatementEnd

CREATE TABLE namespaces (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name        text        NOT NULL,
    description text        NOT NULL DEFAULT '',
    created_at  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT namespaces_name_key UNIQUE (name),
    CONSTRAINT namespaces_name_format CHECK (name ~ '^[a-z][a-z0-9-]{0,62}\.[a-z][a-z0-9-]{0,62}$')
);

-- +goose Down
DROP TABLE namespaces;
DROP FUNCTION forbid_mutation();
