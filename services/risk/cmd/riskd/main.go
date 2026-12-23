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
	"github.com/rohmantr/saga-pattern/services/risk/internal/adapter/httpapi"
	"github.com/rohmantr/saga-pattern/services/risk/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/risk/internal/app"
	"github.com/rohmantr/saga-pattern/services/risk/internal/config"
	"github.com/rohmantr/saga-pattern/services/risk/migrations"
)

const consumerName = "risk-transfer-initiated"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "riskd:", err)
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
	otelCfg, err := otelx.LoadConfig("risk-service")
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
	if err := app.ValidateSeed(ctx, store); err != nil {
		return err
	}
	svc := app.New(store)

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

		cons, err := eventbus.EnsureConsumer(ctx, js, eventbus.ConsumerConfig{
			Stream:        eventbus.StreamTransfer,
			Durable:       consumerName,
			FilterSubject: eventbus.SubjectTransferInitiated,
			MaxDeliver:    cfg.EventBus.MaxDeliver,
			AckWait:       cfg.EventBus.AckWait,
			MaxAckPending: cfg.EventBus.MaxAckPending,
			BackOff:       cfg.EventBus.BackOff,
		})
		if err != nil {
			return err
		}
		handler := svc.HandleTransferInitiated()
		consumerWG.Add(1)
		go func() {
			defer consumerWG.Done()
			if err := eventbus.Consume(ctx, cons, func(cctx context.Context, msg jetstream.Msg) {
				consCtx, span := eventbus.ConsumeSpan(cctx, otel.Tracer("risk-service"), msg)
				defer span.End()
				res := idempotency.Consume(consCtx, js, store, consumerName, cfg.EventBus, msg, handler)
				if res.Err != nil {
					log.ErrorContext(consCtx, "consumer message failed", "consumer", consumerName, "poison", res.Poison, "error", res.Err)
				}
			}); err != nil {
				log.ErrorContext(ctx, "consumer stopped", "consumer", consumerName, "error", err)
			}
		}()
	} else {
		log.InfoContext(ctx, "nats disabled; outbox relay and consumer inactive")
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.Handle("/", otelhttp.NewHandler(httpapi.New(pool.Ping), "risk-api", otelhttp.WithSpanNameFormatter(httpx.SpanNameFormatter)))

	srv := httpx.NewServer(cfg.HTTPAddr, httpx.SecurityHeaders(mux))

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	log.InfoContext(ctx, "risk listening", "addr", cfg.HTTPAddr, "env", cfg.AppEnv, "nats_enabled", js != nil)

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
