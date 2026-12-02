package pgtest

import (
	"context"
	"flag"
	"fmt"
	"os"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/gbbelskij/diplom/internal/storage/postgres"
)

const (
	Image        = "postgres:17.12-alpine"
	templateName = "config_platform_template"
)

type Server struct {
	container *tcpostgres.PostgresContainer
	admin     *pgxpool.Pool
	baseCfg   *pgxpool.Config
	counter   atomic.Int64
}

var shared *Server

func Main(m *testing.M) {
	flag.Parse()
	if testing.Short() {
		os.Exit(m.Run())
	}
	ctx := context.Background()
	srv, err := Start(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, "start postgres:", err)
		os.Exit(1)
	}
	shared = srv
	code := m.Run()
	if err := srv.Close(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "stop postgres:", err)
	}
	os.Exit(code)
}

func NewDatabase(t testing.TB) *pgxpool.Pool {
	t.Helper()
	if shared == nil {
		t.Skip("postgres integration tests are skipped in -short mode")
	}
	return shared.NewDatabase(t)
}

func Start(ctx context.Context) (*Server, error) {
	container, err := tcpostgres.Run(ctx, Image,
		tcpostgres.WithDatabase("postgres"),
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("postgres"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		return nil, fmt.Errorf("run container: %w", err)
	}
	srv := &Server{container: container}
	if err := srv.init(ctx); err != nil {
		_ = srv.Close(ctx)
		return nil, err
	}
	return srv, nil
}

func (s *Server) init(ctx context.Context) error {
	dsn, err := s.container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		return fmt.Errorf("connection string: %w", err)
	}
	s.baseCfg, err = pgxpool.ParseConfig(dsn)
	if err != nil {
		return fmt.Errorf("parse dsn: %w", err)
	}
	s.admin, err = pgxpool.NewWithConfig(ctx, s.baseCfg.Copy())
	if err != nil {
		return fmt.Errorf("connect admin: %w", err)
	}
	if _, err := s.admin.Exec(ctx, "CREATE DATABASE "+templateName); err != nil {
		return fmt.Errorf("create template database: %w", err)
	}
	tmpl, err := s.connect(ctx, templateName)
	if err != nil {
		return err
	}
	defer tmpl.Close()
	return postgres.Migrate(ctx, tmpl)
}

func (s *Server) NewDatabase(t testing.TB) *pgxpool.Pool {
	t.Helper()
	ctx := t.Context()
	name := fmt.Sprintf("test_%d", s.counter.Add(1))
	if _, err := s.admin.Exec(ctx, "CREATE DATABASE "+name+" TEMPLATE "+templateName); err != nil {
		t.Fatalf("create database %s: %v", name, err)
	}
	pool, err := s.connect(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		_, _ = s.admin.Exec(context.Background(), "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	})
	return pool
}

func (s *Server) connect(ctx context.Context, database string) (*pgxpool.Pool, error) {
	cfg := s.baseCfg.Copy()
	cfg.ConnConfig.Database = database
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect %s: %w", database, err)
	}
	return pool, nil
}

func (s *Server) Close(ctx context.Context) error {
	if s.admin != nil {
		s.admin.Close()
	}
	return s.container.Terminate(ctx)
}
