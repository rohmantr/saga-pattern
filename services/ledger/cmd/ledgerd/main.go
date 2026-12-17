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
	"github.com/rohmantr/saga-pattern/pkg/outbox"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/httpapi"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/config"
	"github.com/rohmantr/saga-pattern/services/ledger/migrations"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "ledgerd:", err)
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
	svc := app.New(store, cfg.HoldTTL)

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

	var relay *outbox.Relay
	var consumerWG sync.WaitGroup
	if js != nil {
		if err := eventbus.EnsureStreams(ctx, js, cfg.EventBus); err != nil {
			return err
		}
		relay = outbox.NewRelay(store, cfg.Outbox, func(cctx context.Context, ev outbox.Event) error {
			return eventbus.PublishRaw(cctx, js, ev.Subject, ev.ID.String(), ev.Payload, ev.Headers)
		})
		relay.Start(ctx)

		const consumerName = "ledger-saga"
		cons, err := eventbus.EnsureConsumer(ctx, js, eventbus.ConsumerConfig{
			Stream:  eventbus.StreamLedger,
			Durable: consumerName,
			FilterSubjects: []string{
				eventbus.SubjectLedgerHoldRequested,
				eventbus.SubjectLedgerCaptureRequested,
				eventbus.SubjectLedgerReleaseRequested,
			},
			MaxDeliver:    cfg.EventBus.MaxDeliver,
			AckWait:       cfg.EventBus.AckWait,
			MaxAckPending: cfg.EventBus.MaxAckPending,
			BackOff:       cfg.EventBus.BackOff,
		})
		if err != nil {
			return err
		}
		handler := svc.EventHandler()
		consumerWG.Add(1)
		go func() {
			defer consumerWG.Done()
			if err := eventbus.Consume(ctx, cons, func(cctx context.Context, msg jetstream.Msg) {
				res := idempotency.HandleMsg(cctx, js, store, consumerName, cfg.EventBus, msg, handler)
				if res.Err != nil {
					log.Error("consumer message failed", "consumer", consumerName, "subject", msg.Subject(), "poison", res.Poison, "error", res.Err)
				}
			}); err != nil {
				log.Error("consumer stopped", "consumer", consumerName, "error", err)
			}
		}()
	} else {
		log.Info("nats disabled; outbox relay and ledger consumers inactive")
	}
	consumerWG.Add(1)
	go func() {
		defer consumerWG.Done()
		app.RunHoldExpiry(ctx, svc, cfg.ExpiryInterval, cfg.ExpiryBatch, log)
	}()

	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.Handle("/", httpapi.New(svc, cfg.AppEnv, pool.Ping))

	srv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	log.Info("ledger listening", "addr", cfg.HTTPAddr, "env", cfg.AppEnv, "nats_enabled", js != nil,
		"hold_expiry_interval", cfg.ExpiryInterval.String())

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
	if relay != nil {
		relay.Stop()
	}
	consumerWG.Wait()
	if serveFailure != nil {
		return serveFailure
	}
	return shutdownErr
}
