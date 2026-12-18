package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/httpx"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/logger"
	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/services/notification/internal/adapter/httpapi"
	"github.com/rohmantr/saga-pattern/services/notification/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/notification/internal/adapter/webhook"
	"github.com/rohmantr/saga-pattern/services/notification/internal/app"
	"github.com/rohmantr/saga-pattern/services/notification/internal/config"
	"github.com/rohmantr/saga-pattern/services/notification/migrations"
)

const consumerName = "notification-transfer-events"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "notificationd:", err)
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
	svc := app.New(store, app.DefaultBreakerCooldown)
	sender := webhook.New(cfg.WebhookURL, log)

	nc, err := eventbus.Connect(ctx, cfg.EventBus.NATSURL)
	if err != nil {
		return err
	}
	if nc != nil {
		defer nc.Close()
	}
	js, err := eventbus.JetStream(nc)
	if err != nil {
		return err
	}

	var consumerWG sync.WaitGroup
	if js != nil {
		if err := eventbus.EnsureStreams(ctx, js, cfg.EventBus); err != nil {
			return err
		}
		cons, err := eventbus.EnsureConsumer(ctx, js, eventbus.ConsumerConfig{
			Stream:  eventbus.StreamTransfer,
			Durable: consumerName,
			FilterSubjects: []string{
				eventbus.SubjectTransferCompleted,
				eventbus.SubjectTransferFailed,
			},
			MaxDeliver:    cfg.EventBus.MaxDeliver,
			AckWait:       cfg.EventBus.AckWait,
			MaxAckPending: cfg.EventBus.MaxAckPending,
			BackOff:       cfg.EventBus.BackOff,
		})
		if err != nil {
			return err
		}
		handler := svc.HandleTransferResult()
		consumerWG.Add(1)
		go func() {
			defer consumerWG.Done()
			if err := eventbus.Consume(ctx, cons, func(cctx context.Context, msg jetstream.Msg) {
				res := idempotency.HandleMsg(cctx, js, store, consumerName, cfg.EventBus, msg, handler)
				if res.Err != nil {
					log.Error("consumer message failed", "consumer", consumerName, "poison", res.Poison, "error", res.Err)
				}
			}); err != nil {
				log.Error("consumer stopped", "consumer", consumerName, "error", err)
			}
		}()
	} else {
		log.Info("nats disabled; consumer inactive")
	}

	consumerWG.Add(1)
	go func() {
		defer consumerWG.Done()
		app.RunDelivery(ctx, svc, sender, cfg.ScanInterval, cfg.ScanBatch, log)
	}()

	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.Handle("/", httpapi.New(pool.Ping))

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	log.Info("notification listening", "addr", cfg.HTTPAddr, "env", cfg.AppEnv,
		"nats_enabled", js != nil, "webhook_target", cfg.WebhookURL != "")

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
	consumerWG.Wait()
	if serveFailure != nil {
		return serveFailure
	}
	return shutdownErr
}
