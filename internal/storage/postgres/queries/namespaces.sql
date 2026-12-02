-- name: CreateNamespace :one
INSERT INTO namespaces (name, description)
VALUES (@name, @description)
RETURNING *;

-- name: GetNamespaceByName :one
SELECT *
FROM namespaces
WHERE name = @name;

-- name: ListNamespaces :many
SELECT n.id,
       n.name,
       n.description,
       n.created_at,
       count(c.id) FILTER (WHERE c.deleted_at IS NULL) AS config_count
FROM namespaces n
LEFT JOIN configs c ON c.namespace_id = n.id
WHERE n.name > @after_name::text
  AND (@query::text = '' OR strpos(n.name, @query::text) > 0)
GROUP BY n.id
ORDER BY n.name
LIMIT @page_limit;
