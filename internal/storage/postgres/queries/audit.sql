-- name: InsertAuditEntry :one
INSERT INTO audit_log (namespace_id, actor, action, target, version, diff, comment)
VALUES (@namespace_id, @actor, @action, @target, sqlc.narg(version), sqlc.narg(diff), @comment)
RETURNING *;

-- name: ListAuditEntries :many
SELECT a.id,
       n.name AS namespace,
       a.actor,
       a.action,
       a.target,
       a.version,
       a.diff,
       a.comment,
       a.created_at
FROM audit_log a
JOIN namespaces n ON n.id = a.namespace_id
WHERE (sqlc.narg(namespace)::text IS NULL OR n.name = sqlc.narg(namespace)::text)
  AND (sqlc.narg(actor)::text IS NULL OR a.actor = sqlc.narg(actor)::text)
  AND (sqlc.narg(action)::text IS NULL OR a.action = sqlc.narg(action)::text)
  AND (sqlc.narg(start_time)::timestamptz IS NULL OR a.created_at >= sqlc.narg(start_time)::timestamptz)
  AND (sqlc.narg(end_time)::timestamptz IS NULL OR a.created_at < sqlc.narg(end_time)::timestamptz)
  AND a.id < @before_id
ORDER BY a.id DESC
LIMIT @page_limit;
