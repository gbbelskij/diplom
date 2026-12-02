-- name: GetConfigByKey :one
SELECT c.*
FROM configs c
JOIN namespaces n ON n.id = c.namespace_id
WHERE n.name = @namespace
  AND c.key = @key;

-- name: InsertConfig :one
INSERT INTO configs (namespace_id, key, kind, current_version, schema_id)
VALUES (@namespace_id, @key, @kind, 1, sqlc.narg(schema_id))
ON CONFLICT (namespace_id, key) DO NOTHING
RETURNING *;

-- name: AdvanceConfigVersion :one
UPDATE configs
SET current_version = current_version + 1,
    schema_id       = CASE WHEN @set_schema::boolean THEN sqlc.narg(schema_id)::bigint ELSE schema_id END,
    deleted_at      = CASE WHEN @deleted::boolean THEN now() END,
    updated_at      = now()
WHERE id = @id
  AND current_version = @expected_version
RETURNING *;

-- name: InsertConfigVersion :one
INSERT INTO config_versions (config_id, version, change_type, content, content_hash, author, comment, restored_from)
VALUES (@config_id, @version, @change_type, sqlc.narg(content), sqlc.narg(content_hash), @author, @comment,
        sqlc.narg(restored_from))
RETURNING *;

-- name: GetConfigVersion :one
SELECT *
FROM config_versions
WHERE config_id = @config_id
  AND version = @version;

-- name: ListConfigVersions :many
SELECT config_id,
       version,
       revision,
       change_type,
       content_hash,
       author,
       comment,
       restored_from,
       created_at
FROM config_versions
WHERE config_id = @config_id
  AND version < @before_version
ORDER BY version DESC
LIMIT @page_limit;

-- name: ListConfigs :many
SELECT c.*,
       s.name    AS schema_name,
       s.version AS schema_version
FROM configs c
LEFT JOIN schemas s ON s.id = c.schema_id
WHERE c.namespace_id = @namespace_id
  AND c.key > @after_key::text
  AND (@query::text = '' OR strpos(c.key, @query::text) > 0)
  AND (@kind::text = '' OR c.kind = @kind::text)
  AND (@show_deleted::boolean OR c.deleted_at IS NULL)
ORDER BY c.key
LIMIT @page_limit;

-- name: ListCurrentVersions :many
SELECT n.name AS namespace,
       c.key,
       c.current_version,
       c.deleted_at IS NOT NULL AS deleted
FROM configs c
JOIN namespaces n ON n.id = c.namespace_id;

-- name: GetCurrentSnapshots :many
SELECT n.name AS namespace,
       c.key,
       c.kind,
       v.version,
       v.revision,
       v.change_type,
       v.content,
       v.content_hash,
       v.author,
       v.created_at
FROM configs c
JOIN namespaces n ON n.id = c.namespace_id
JOIN config_versions v ON v.config_id = c.id AND v.version = c.current_version
WHERE n.name = @namespace
  AND (cardinality(@keys::text[]) = 0 OR c.key = ANY (@keys::text[]));
