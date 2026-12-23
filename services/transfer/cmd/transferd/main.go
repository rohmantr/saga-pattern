package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"

	"github.com/rohmantr/saga-pattern/pkg/eventbus"
	"github.com/rohmantr/saga-pattern/pkg/httpx"
	"github.com/rohmantr/saga-pattern/pkg/idempotency"
	"github.com/rohmantr/saga-pattern/pkg/logger"
	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/pkg/otelx"
	"github.com/rohmantr/saga-pattern/pkg/outbox"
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
	otelCfg, err := otelx.LoadConfig("transfer-service")
	if err != nil {
		return err
	}
	otelCfg.Environment = cfg.AppEnv
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	tp, err := otelx.New(ctx, otelCfg)
	if err != nil {
		return err
	}
	defer func() { _ = otelx.Shutdown(ctx, tp) }()
	if tp == nil {
		log.InfoContext(ctx, "tracing disabled; OTEL_EXPORTER_OTLP_ENDPOINT is empty")
	}

	pool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("db pool: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(ctx); err != nil {
		return fmt.Errorf("db ping: %w", err)
	}
	if err := migrations.Up(cfg.MigrateDatabaseURL); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	store := postgres.New(pool)
	svc := app.New(store, cfg.TransferDeadline, cfg.IdempotencyTTL)

	nc, err := eventbus.ConnectWithCredentials(ctx, cfg.EventBus.NATSURL, cfg.EventBus.NATSUser, cfg.EventBus.NATSPassword)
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

		if err := startConsumer(ctx, &consumerWG, js, cfg.EventBus, log, eventbus.ConsumerConfig{
			Stream:         eventbus.StreamRisk,
			Durable:        "transfer-saga-risk",
			FilterSubjects: []string{eventbus.SubjectRiskApproved, eventbus.SubjectRiskRejected},
		}, store, svc.SagaHandler("transfer-saga-risk", log)); err != nil {
			return err
		}
		if err := startConsumer(ctx, &consumerWG, js, cfg.EventBus, log, eventbus.ConsumerConfig{
			Stream:  eventbus.StreamLedger,
			Durable: "transfer-saga-ledger",
			FilterSubjects: []string{
				eventbus.SubjectLedgerFundsHeld,
				eventbus.SubjectLedgerHoldFailed,
				eventbus.SubjectLedgerTransferCaptured,
				eventbus.SubjectLedgerCaptureFailed,
			},
		}, store, svc.SagaHandler("transfer-saga-ledger", log)); err != nil {
			return err
		}
	} else {
		log.InfoContext(ctx, "nats disabled; outbox relay and saga consumers inactive")
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.Handle("/", otelhttp.NewHandler(httpapi.New(svc, cfg.AppEnv, pool.Ping), "transfer-api", otelhttp.WithSpanNameFormatter(httpx.SpanNameFormatter)))

	srv := httpx.NewServer(cfg.HTTPAddr, httpx.SecurityHeaders(mux))

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	cleanup := app.NewCleanup(store)
	cleanupDone := make(chan struct{})
	go func() {
		defer close(cleanupDone)
		app.RunCleanup(ctx, cfg.IdempotencyCleanupInterval, func(ctx context.Context) {
			deleted, err := cleanup.Drain(ctx)
			if err != nil {
				log.ErrorContext(ctx, "idempotency cleanup", "error", err)
				return
			}
			if deleted > 0 {
				log.InfoContext(ctx, "idempotency cleanup", "deleted", deleted)
			}
		})
	}()
	consumerWG.Add(1)
	go func() {
		defer consumerWG.Done()
		app.RunTimeout(ctx, svc, cfg.TimeoutScanInterval, cfg.TimeoutScanBatch, log)
	}()
	log.InfoContext(ctx, "transfer listening", "addr", cfg.HTTPAddr, "env", cfg.AppEnv,
		"deadline", cfg.TransferDeadline.String(),
		"idempotency_ttl", cfg.IdempotencyTTL.String(),
		"cleanup_interval", cfg.IdempotencyCleanupInterval.String(),
		"nats_enabled", js != nil,
		"timeout_scan_interval", cfg.TimeoutScanInterval.String())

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
	if relay != nil {
		relay.Stop()
	}
	consumerWG.Wait()
	if serveFailure != nil {
		return serveFailure
	}
	return shutdownErr
}

func startConsumer(
	ctx context.Context,
	wg *sync.WaitGroup,
	js jetstream.JetStream,
	ebCfg eventbus.Config,
	log *slog.Logger,
	cc eventbus.ConsumerConfig,
	store idempotency.Store[app.Tx],
	handler idempotency.Handler[app.Tx],
) error {
	cc.MaxDeliver = ebCfg.MaxDeliver
	cc.AckWait = ebCfg.AckWait
	cc.MaxAckPending = ebCfg.MaxAckPending
	cc.BackOff = ebCfg.BackOff
	cons, err := eventbus.EnsureConsumer(ctx, js, cc)
	if err != nil {
		return err
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := eventbus.Consume(ctx, cons, func(cctx context.Context, msg jetstream.Msg) {
			consCtx, span := eventbus.ConsumeSpan(cctx, otel.Tracer("transfer-service"), msg)
			defer span.End()
			res := idempotency.Consume(consCtx, js, store, cc.Durable, ebCfg, msg, handler)
			if res.Err != nil {
				log.ErrorContext(consCtx, "consumer message failed", "consumer", cc.Durable, "subject", msg.Subject(), "poison", res.Poison, "error", res.Err)
			}
		}); err != nil {
			log.ErrorContext(ctx, "consumer stopped", "consumer", cc.Durable, "error", err)
		}
	}()
	return nil
}
