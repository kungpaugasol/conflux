package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/cache/semantic"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("SEMANTIC_POSTGRES_DSN"), "Postgres DSN")
	dir := flag.String("dir", os.Getenv("MIGRATIONS_DIR"), "directory containing *.sql migrations")
	timeout := flag.Duration("timeout", 30*time.Second, "migration timeout")
	flag.Parse()
	if *dsn == "" {
		fmt.Fprintln(os.Stderr, "migrate: -dsn or SEMANTIC_POSTGRES_DSN is required")
		os.Exit(1)
	}
	if *dir == "" {
		*dir = "database/migrations"
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	pool, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		slog.Error("migrate: connect", "err", err)
		os.Exit(1)
	}
	defer pool.Close()
	if err := semantic.ApplyMigrations(ctx, pool, *dir); err != nil {
		slog.Error("migrate: apply", "err", err)
		os.Exit(1)
	}
	slog.Info("migrate: applied", "dir", *dir)
}
