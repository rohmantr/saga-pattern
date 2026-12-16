package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rohmantr/saga-pattern/pkg/httpx"
	"github.com/rohmantr/saga-pattern/pkg/logger"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/adapter/httpapi"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/app"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/config"
	"github.com/rohmantr/saga-pattern/services/transfer/migrations"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "transferd:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log, err := logger.New(os.Stdout, cfg.LogLevel)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("db pool: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("db ping: %w", err)
	}
	if err := migrations.Up(cfg.DatabaseURL); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	store := postgres.New(pool)
	svc := app.New(store, cfg.TransferDeadline, cfg.IdempotencyTTL)
	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           httpapi.New(svc, cfg.AppEnv, pool.Ping),
		ReadHeaderTimeout: 5 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	cleanup := app.NewCleanup(store)
	cleanupDone := make(chan struct{})
	go func() {
		defer close(cleanupDone)
		app.RunCleanup(ctx, cfg.IdempotencyCleanupInterval, func(ctx context.Context) {
			deleted, err := cleanup.Drain(ctx)
			if err != nil {
				log.Error("idempotency cleanup", "error", err)
				return
			}
			if deleted > 0 {
				log.Info("idempotency cleanup", "deleted", deleted)
			}
		})
	}()
	log.Info("transfer listening", "addr", cfg.HTTPAddr, "env", cfg.AppEnv,
		"deadline", cfg.TransferDeadline.String(),
		"idempotency_ttl", cfg.IdempotencyTTL.String(),
		"cleanup_interval", cfg.IdempotencyCleanupInterval.String())

	var serveFailure error
	select {
	case <-ctx.Done():
	case err := <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) {
			serveFailure = err
		}
	}
	shutdownErr := httpx.Shutdown(srv, 0)
	stop()
	<-cleanupDone
	if serveFailure != nil {
		return serveFailure
	}
	return shutdownErr
}
