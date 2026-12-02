-- name: InsertSchema :one
INSERT INTO schemas (namespace_id, name, version, json_schema, author)
SELECT @namespace_id, @name::text, coalesce(max(s.version), 0) + 1, @json_schema, @author
FROM schemas s
WHERE s.namespace_id = @namespace_id
  AND s.name = @name::text
RETURNING *;

-- name: GetSchemaByID :one
SELECT *
FROM schemas
WHERE id = @id;

-- name: GetSchemaVersion :one
SELECT *
FROM schemas
WHERE namespace_id = @namespace_id
  AND name = @name
  AND version = @version;

-- name: GetLatestSchema :one
SELECT *
FROM schemas
WHERE namespace_id = @namespace_id
  AND name = @name
ORDER BY version DESC
LIMIT 1;

-- name: ListLatestSchemas :many
SELECT DISTINCT ON (name) *
FROM schemas
WHERE namespace_id = @namespace_id
  AND name > @after_name::text
ORDER BY name, version DESC
LIMIT @page_limit;
