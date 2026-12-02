-- name: InsertOutboxEvent :one
INSERT INTO outbox (aggregate_key, event_type, payload, headers)
VALUES (@aggregate_key, @event_type, @payload, @headers)
RETURNING id;

-- name: FetchPendingOutboxEvents :many
SELECT id, aggregate_key, event_type, payload, headers, created_at
FROM outbox
WHERE published_at IS NULL
ORDER BY id
LIMIT @batch_size
FOR UPDATE SKIP LOCKED;

-- name: MarkOutboxEventsPublished :execrows
UPDATE outbox
SET published_at = now()
WHERE id = ANY (@ids::bigint[])
  AND published_at IS NULL;

-- name: DeletePublishedOutboxEvents :execrows
DELETE
FROM outbox
WHERE published_at < @published_before::timestamptz;

-- name: GetOutboxBacklog :one
SELECT count(*)                         AS pending,
       coalesce(min(created_at), now())::timestamptz AS oldest_created_at
FROM outbox
WHERE published_at IS NULL;
