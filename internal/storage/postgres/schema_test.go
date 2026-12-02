package postgres_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	configplatformv1 "github.com/gbbelskij/diplom/api/gen/go/configplatform/v1"
	"github.com/gbbelskij/diplom/internal/storage/postgres"
	"github.com/gbbelskij/diplom/internal/storage/postgres/db"
	"github.com/gbbelskij/diplom/internal/testutil/pgtest"
)

const (
	codeRestrictViolation   = "23001"
	codeForeignKeyViolation = "23503"
	codeUniqueViolation     = "23505"
	codeCheckViolation      = "23514"
)

func TestMain(m *testing.M) {
	pgtest.Main(m)
}

type change struct {
	key          string
	expected     int64
	changeType   string
	content      *string
	restoredFrom *int64
}

func putVersion(ctx context.Context, pool *pgxpool.Pool, ns db.Namespace, c change) (db.ConfigVersion, error) {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return db.ConfigVersion{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	q := db.New(tx)

	var cfg db.Config
	if c.expected == 0 {
		cfg, err = q.InsertConfig(ctx, db.InsertConfigParams{NamespaceID: ns.ID, Key: c.key, Kind: "json"})
	} else {
		var current db.Config
		current, err = q.GetConfigByKey(ctx, db.GetConfigByKeyParams{Namespace: ns.Name, Key: c.key})
		if err != nil {
			return db.ConfigVersion{}, err
		}
		cfg, err = q.AdvanceConfigVersion(ctx, db.AdvanceConfigVersionParams{
			ID:              current.ID,
			ExpectedVersion: c.expected,
			Deleted:         c.changeType == "deleted",
		})
	}
	if err != nil {
		return db.ConfigVersion{}, err
	}

	var (
		content []byte
		hash    *string
	)
	if c.content != nil {
		content = []byte(*c.content)
		sum := sha256.Sum256(content)
		h := hex.EncodeToString(sum[:])
		hash = &h
	}
	version, err := q.InsertConfigVersion(ctx, db.InsertConfigVersionParams{
		ConfigID:     cfg.ID,
		Version:      cfg.CurrentVersion,
		ChangeType:   c.changeType,
		Content:      content,
		ContentHash:  hash,
		Author:       "alice",
		Comment:      c.changeType,
		RestoredFrom: c.restoredFrom,
	})
	if err != nil {
		return db.ConfigVersion{}, err
	}
	if _, err := q.InsertAuditEntry(ctx, db.InsertAuditEntryParams{
		NamespaceID: ns.ID,
		Actor:       "alice",
		Action:      auditAction(c.changeType),
		Target:      c.key,
		Version:     &version.Version,
		Diff:        []byte(`[]`),
	}); err != nil {
		return db.ConfigVersion{}, err
	}
	if _, err := q.InsertOutboxEvent(ctx, db.InsertOutboxEventParams{
		AggregateKey: ns.Name,
		EventType:    "config." + c.changeType,
		Payload:      []byte(c.key),
		Headers:      []byte(`{"traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}`),
	}); err != nil {
		return db.ConfigVersion{}, err
	}
	return version, tx.Commit(ctx)
}

func auditAction(changeType string) string {
	switch changeType {
	case "rolled_back":
		return "config.rollback"
	case "deleted":
		return "config.delete"
	default:
		return "config.put"
	}
}

func createNamespace(t *testing.T, q *db.Queries, name string) db.Namespace {
	t.Helper()
	ns, err := q.CreateNamespace(t.Context(), db.CreateNamespaceParams{Name: name, Description: name})
	require.NoError(t, err)
	return ns
}

func requirePgCode(t *testing.T, err error, code string) {
	t.Helper()
	var pgErr *pgconn.PgError
	require.ErrorAs(t, err, &pgErr)
	require.Equal(t, code, pgErr.Code, pgErr.Message)
}

func TestConfigVersionLifecycle(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	ctx := t.Context()
	q := db.New(pool)
	ns := createNamespace(t, q, "payments.prod")

	v1, err := putVersion(ctx, pool, ns, change{key: "rate-limits", changeType: "created", content: new(`{"rps": 100}`)})
	require.NoError(t, err)
	assert.EqualValues(t, 1, v1.Version)

	v2, err := putVersion(ctx, pool, ns, change{key: "rate-limits", expected: 1, changeType: "updated", content: new(`{"rps": 200}`)})
	require.NoError(t, err)
	assert.EqualValues(t, 2, v2.Version)
	assert.Greater(t, v2.Revision, v1.Revision)

	_, err = putVersion(ctx, pool, ns, change{key: "rate-limits", expected: 1, changeType: "updated", content: new(`{"rps": 300}`)})
	require.ErrorIs(t, err, pgx.ErrNoRows, "stale expected_version must not advance the config")

	v3, err := putVersion(ctx, pool, ns, change{key: "rate-limits", expected: 2, changeType: "rolled_back", content: new(`{"rps": 100}`), restoredFrom: new(int64(1))})
	require.NoError(t, err)
	assert.EqualValues(t, 3, v3.Version)
	assert.JSONEq(t, string(v1.Content), string(v3.Content))

	v4, err := putVersion(ctx, pool, ns, change{key: "rate-limits", expected: 3, changeType: "deleted"})
	require.NoError(t, err)
	assert.Nil(t, v4.Content)

	cfg, err := q.GetConfigByKey(ctx, db.GetConfigByKeyParams{Namespace: ns.Name, Key: "rate-limits"})
	require.NoError(t, err)
	assert.EqualValues(t, 4, cfg.CurrentVersion)
	assert.NotNil(t, cfg.DeletedAt)

	history, err := q.ListConfigVersions(ctx, db.ListConfigVersionsParams{ConfigID: cfg.ID, BeforeVersion: math.MaxInt64, PageLimit: 10})
	require.NoError(t, err)
	require.Len(t, history, 4)
	for i, row := range history {
		assert.EqualValues(t, 4-i, row.Version)
		if i > 0 {
			assert.Less(t, row.Revision, history[i-1].Revision)
		}
	}

	page, err := q.ListConfigVersions(ctx, db.ListConfigVersionsParams{ConfigID: cfg.ID, BeforeVersion: 3, PageLimit: 1})
	require.NoError(t, err)
	require.Len(t, page, 1)
	assert.EqualValues(t, 2, page[0].Version)

	snapshots, err := q.GetCurrentSnapshots(ctx, db.GetCurrentSnapshotsParams{Namespace: ns.Name, Keys: []string{}})
	require.NoError(t, err)
	require.Len(t, snapshots, 1)
	assert.EqualValues(t, 4, snapshots[0].Version)
	assert.Equal(t, "deleted", snapshots[0].ChangeType)

	index, err := q.ListCurrentVersions(ctx)
	require.NoError(t, err)
	assert.Equal(t, []db.ListCurrentVersionsRow{{Namespace: ns.Name, Key: "rate-limits", CurrentVersion: 4, Deleted: true}}, index)

	audit, err := q.ListAuditEntries(ctx, db.ListAuditEntriesParams{Namespace: &ns.Name, BeforeID: math.MaxInt64, PageLimit: 100})
	require.NoError(t, err)
	require.Len(t, audit, 4)
	assert.Equal(t, "config.delete", audit[0].Action)
	assert.Equal(t, "config.put", audit[3].Action)

	rollbacks, err := q.ListAuditEntries(ctx, db.ListAuditEntriesParams{Action: new("config.rollback"), BeforeID: math.MaxInt64, PageLimit: 100})
	require.NoError(t, err)
	require.Len(t, rollbacks, 1)
	assert.EqualValues(t, 3, *rollbacks[0].Version)

	backlog, err := q.GetOutboxBacklog(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 4, backlog.Pending)
}

func TestHistoryIsAppendOnly(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	ctx := t.Context()
	q := db.New(pool)
	ns := createNamespace(t, q, "payments.prod")
	_, err := putVersion(ctx, pool, ns, change{key: "rate-limits", changeType: "created", content: new(`{}`)})
	require.NoError(t, err)
	_, err = q.InsertSchema(ctx, db.InsertSchemaParams{NamespaceID: ns.ID, Name: "rate-limits", JsonSchema: []byte(`{"type":"object"}`), Author: "alice"})
	require.NoError(t, err)

	for _, stmt := range []string{
		"UPDATE config_versions SET comment = 'tampered'",
		"DELETE FROM config_versions",
		"UPDATE audit_log SET actor = 'mallory'",
		"DELETE FROM audit_log",
		"UPDATE schemas SET json_schema = 'true'",
		"DELETE FROM schemas",
	} {
		t.Run(stmt, func(t *testing.T) {
			_, err := pool.Exec(ctx, stmt)
			requirePgCode(t, err, codeRestrictViolation)
		})
	}
}

func TestCurrentVersionMustExist(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	ctx := t.Context()
	ns := createNamespace(t, db.New(pool), "payments.prod")

	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	_, err = db.New(tx).InsertConfig(ctx, db.InsertConfigParams{NamespaceID: ns.ID, Key: "orphan", Kind: "json"})
	require.NoError(t, err, "the current_version reference is checked at commit time")
	requirePgCode(t, tx.Commit(ctx), codeForeignKeyViolation)
}

func TestVersionRowInvariants(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	ctx := t.Context()
	q := db.New(pool)
	ns := createNamespace(t, q, "payments.prod")
	v1, err := putVersion(ctx, pool, ns, change{key: "rate-limits", changeType: "created", content: new(`{}`)})
	require.NoError(t, err)

	hash := "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
	cases := []struct {
		name   string
		params db.InsertConfigVersionParams
		code   string
	}{
		{"duplicate version", db.InsertConfigVersionParams{Version: 1, ChangeType: "updated", Content: []byte(`{}`), ContentHash: &hash}, codeUniqueViolation},
		{"unknown change type", db.InsertConfigVersionParams{Version: 2, ChangeType: "patched", Content: []byte(`{}`), ContentHash: &hash}, codeCheckViolation},
		{"update without content", db.InsertConfigVersionParams{Version: 2, ChangeType: "updated"}, codeCheckViolation},
		{"delete with content", db.InsertConfigVersionParams{Version: 2, ChangeType: "deleted", Content: []byte(`{}`), ContentHash: &hash}, codeCheckViolation},
		{"content without hash", db.InsertConfigVersionParams{Version: 2, ChangeType: "updated", Content: []byte(`{}`)}, codeCheckViolation},
		{"rollback without source", db.InsertConfigVersionParams{Version: 2, ChangeType: "rolled_back", Content: []byte(`{}`), ContentHash: &hash}, codeCheckViolation},
		{"rollback to the future", db.InsertConfigVersionParams{Version: 2, ChangeType: "rolled_back", Content: []byte(`{}`), ContentHash: &hash, RestoredFrom: new(int64(2))}, codeCheckViolation},
		{"rollback to missing version", db.InsertConfigVersionParams{Version: 5, ChangeType: "rolled_back", Content: []byte(`{}`), ContentHash: &hash, RestoredFrom: new(int64(3))}, codeForeignKeyViolation},
		{"zero version", db.InsertConfigVersionParams{Version: 0, ChangeType: "updated", Content: []byte(`{}`), ContentHash: &hash}, codeCheckViolation},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.params.ConfigID = v1.ConfigID
			tc.params.Author = "alice"
			_, err := q.InsertConfigVersion(ctx, tc.params)
			requirePgCode(t, err, tc.code)
		})
	}
}

func TestSchemas(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	ctx := t.Context()
	q := db.New(pool)
	payments := createNamespace(t, q, "payments.prod")
	billing := createNamespace(t, q, "billing.prod")

	insert := func(ns db.Namespace, name string) db.Schema {
		t.Helper()
		s, err := q.InsertSchema(ctx, db.InsertSchemaParams{NamespaceID: ns.ID, Name: name, JsonSchema: []byte(`{"type":"object"}`), Author: "alice"})
		require.NoError(t, err)
		return s
	}
	first := insert(payments, "rate-limits")
	second := insert(payments, "rate-limits")
	flags := insert(payments, "checkout")
	assert.EqualValues(t, 1, first.Version)
	assert.EqualValues(t, 2, second.Version)
	assert.EqualValues(t, 1, flags.Version)
	assert.EqualValues(t, 1, insert(billing, "rate-limits").Version)

	latest, err := q.GetLatestSchema(ctx, db.GetLatestSchemaParams{NamespaceID: payments.ID, Name: "rate-limits"})
	require.NoError(t, err)
	assert.Equal(t, second.ID, latest.ID)

	listed, err := q.ListLatestSchemas(ctx, db.ListLatestSchemasParams{NamespaceID: payments.ID, AfterName: "", PageLimit: 10})
	require.NoError(t, err)
	require.Len(t, listed, 2)
	assert.Equal(t, flags.ID, listed[0].ID)
	assert.Equal(t, second.ID, listed[1].ID)

	_, err = q.InsertConfig(ctx, db.InsertConfigParams{NamespaceID: billing.ID, Key: "limits", Kind: "json", SchemaID: &first.ID})
	requirePgCode(t, err, codeForeignKeyViolation)

	_, err = q.InsertConfig(ctx, db.InsertConfigParams{NamespaceID: payments.ID, Key: "new-checkout", Kind: "feature_flag", SchemaID: &first.ID})
	requirePgCode(t, err, codeCheckViolation)

	_, err = q.InsertSchema(ctx, db.InsertSchemaParams{NamespaceID: payments.ID, Name: "broken", JsonSchema: []byte(`[1, 2]`), Author: "alice"})
	requirePgCode(t, err, codeCheckViolation)
}

func TestOutbox(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	ctx := t.Context()
	q := db.New(pool)

	listener, err := pool.Acquire(ctx)
	require.NoError(t, err)
	defer listener.Release()
	_, err = listener.Exec(ctx, "LISTEN outbox")
	require.NoError(t, err)

	for i := range 3 {
		_, err := q.InsertOutboxEvent(ctx, db.InsertOutboxEventParams{
			AggregateKey: "payments.prod",
			EventType:    "config.updated",
			Payload:      []byte{byte(i)},
			Headers:      []byte(`{}`),
		})
		require.NoError(t, err)
	}

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	notification, err := listener.Conn().WaitForNotification(waitCtx)
	require.NoError(t, err)
	assert.Equal(t, "outbox", notification.Channel)

	relayA, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = relayA.Rollback(ctx) }()
	relayB, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = relayB.Rollback(ctx) }()

	locked, err := db.New(relayA).FetchPendingOutboxEvents(ctx, 1)
	require.NoError(t, err)
	require.Len(t, locked, 1)

	rest, err := db.New(relayB).FetchPendingOutboxEvents(ctx, 10)
	require.NoError(t, err)
	require.Len(t, rest, 2, "rows locked by another relay must be skipped")
	for _, row := range rest {
		assert.NotEqual(t, locked[0].ID, row.ID)
	}

	marked, err := db.New(relayA).MarkOutboxEventsPublished(ctx, []int64{locked[0].ID})
	require.NoError(t, err)
	assert.EqualValues(t, 1, marked)
	require.NoError(t, relayA.Commit(ctx))
	require.NoError(t, relayB.Commit(ctx))

	backlog, err := q.GetOutboxBacklog(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 2, backlog.Pending)

	again, err := q.MarkOutboxEventsPublished(ctx, []int64{locked[0].ID})
	require.NoError(t, err)
	assert.Zero(t, again, "marking is idempotent")

	removed, err := q.DeletePublishedOutboxEvents(ctx, time.Now().Add(time.Hour))
	require.NoError(t, err)
	assert.EqualValues(t, 1, removed)

	_, err = q.InsertOutboxEvent(ctx, db.InsertOutboxEventParams{AggregateKey: "payments.prod", EventType: "config.updated", Payload: []byte{1}, Headers: []byte(`[]`)})
	requirePgCode(t, err, codeCheckViolation)
}

func TestIdentifierFormatsMatchAPIContract(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	ctx := t.Context()
	q := db.New(pool)
	validator, err := protovalidate.New()
	require.NoError(t, err)
	host := createNamespace(t, q, "host.test")

	namespaces := []string{"payments.prod", "a.b", "svc-1.env-2", "payments", "Payments.prod", "payments.prod.eu", "1payments.prod", "payments.", ".prod", "pay_ments.prod"}
	for _, name := range namespaces {
		t.Run("namespace "+name, func(t *testing.T) {
			apiErr := validator.Validate(&configplatformv1.CreateNamespaceRequest{Name: name})
			_, dbErr := q.CreateNamespace(ctx, db.CreateNamespaceParams{Name: name})
			assert.Equal(t, apiErr == nil, dbErr == nil, "api: %v, db: %v", apiErr, dbErr)
		})
	}

	keys := []string{"rate-limits", "feature.new-checkout", "a", "v2_limits", "0day", "Rate", "rate:limits", "rate/limits", "-rate", ""}
	for _, key := range keys {
		t.Run("key "+key, func(t *testing.T) {
			apiErr := validator.Validate(&configplatformv1.PutConfigRequest{Namespace: host.Name, Key: key, Content: "{}"})
			_, dbErr := q.InsertConfig(ctx, db.InsertConfigParams{NamespaceID: host.ID, Key: key, Kind: "json"})
			var pgErr *pgconn.PgError
			dbRejectsFormat := errors.As(dbErr, &pgErr) && pgErr.Code == codeCheckViolation
			assert.Equal(t, apiErr != nil, dbRejectsFormat, "api: %v, db: %v", apiErr, dbErr)
		})
	}
}

func TestMigrationsRoundTrip(t *testing.T) {
	pool := pgtest.NewDatabase(t)
	ctx := t.Context()
	sqlDB := stdlib.OpenDBFromPool(pool)
	defer func() { _ = sqlDB.Close() }()
	provider, err := postgres.NewMigrator(sqlDB)
	require.NoError(t, err)

	latest := provider.ListSources()[len(provider.ListSources())-1].Version
	current, err := provider.GetDBVersion(ctx)
	require.NoError(t, err)
	require.Equal(t, latest, current)

	_, err = provider.DownTo(ctx, 0)
	require.NoError(t, err)

	var tables int
	require.NoError(t, pool.QueryRow(ctx, `
		SELECT count(*) FROM information_schema.tables
		WHERE table_schema = 'public' AND table_name <> 'goose_db_version'`).Scan(&tables))
	assert.Zero(t, tables)

	_, err = provider.Up(ctx)
	require.NoError(t, err)
	current, err = provider.GetDBVersion(ctx)
	require.NoError(t, err)
	assert.Equal(t, latest, current)
}
