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
	_ "time/tzdata" // Asia/Jakarta must resolve without the host zoneinfo.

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
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/httpapi"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/adapter/postgres"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/config"
	"github.com/rohmantr/saga-pattern/services/ledger/migrations"
)

const jakartaZone = "Asia/Jakarta"

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "ledgerd:", err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) > 1 && os.Args[1] == "recon" {
		return runRecon(os.Args[2:])
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}
	log, err := logger.New(os.Stdout, cfg.LogLevel)
	if err != nil {
		return err
	}
	otelCfg, err := otelx.LoadConfig("ledger-service")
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
	svc := app.New(store, cfg.HoldTTL)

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
				consCtx, span := eventbus.ConsumeSpan(cctx, otel.Tracer("ledger-service"), msg)
				defer span.End()
				res := idempotency.Consume(consCtx, js, store, consumerName, cfg.EventBus, msg, handler)
				if res.Err != nil {
					log.ErrorContext(consCtx, "consumer message failed", "consumer", consumerName, "subject", msg.Subject(), "poison", res.Poison, "error", res.Err)
				}
			}); err != nil {
				log.ErrorContext(ctx, "consumer stopped", "consumer", consumerName, "error", err)
			}
		}()
	} else {
		log.InfoContext(ctx, "nats disabled; outbox relay and ledger consumers inactive")
	}
	consumerWG.Add(1)
	go func() {
		defer consumerWG.Done()
		app.RunHoldExpiry(ctx, svc, cfg.ExpiryInterval, cfg.ExpiryBatch, log)
	}()

	// Reconciliation is an ops job, never on the transfer path: without a
	// transfer DB the worker does not start and readiness stays green.
	if cfg.TransferDatabaseURL != "" {
		transferPool, err := pgxpool.New(ctx, cfg.TransferDatabaseURL)
		if err != nil {
			return fmt.Errorf("transfer db pool: %w", err)
		}
		defer transferPool.Close()
		loc, err := time.LoadLocation(jakartaZone)
		if err != nil {
			return fmt.Errorf("zone %s: %w", jakartaZone, err)
		}
		rec := app.NewReconciler(store, postgres.NewTransferReader(transferPool))
		consumerWG.Add(1)
		go func() {
			defer consumerWG.Done()
			app.RunReconciliation(ctx, rec, cfg.ReconcileInterval, cfg.ReconcileFullHour, cfg.ReconcileFullMinute, loc, log)
		}()
		log.InfoContext(ctx, "reconciliation enabled", "interval", cfg.ReconcileInterval.String(),
			"full_at", fmt.Sprintf("%02d:%02d %s", cfg.ReconcileFullHour, cfg.ReconcileFullMinute, jakartaZone))
	} else {
		log.InfoContext(ctx, "reconciliation disabled; TRANSFER_DATABASE_URL is empty")
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", metrics.Handler())
	mux.Handle("/", otelhttp.NewHandler(httpapi.New(svc, cfg.AppEnv, pool.Ping), "ledger-api", otelhttp.WithSpanNameFormatter(httpx.SpanNameFormatter)))

	srv := httpx.NewServer(cfg.HTTPAddr, httpx.SecurityHeaders(mux))

	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	log.InfoContext(ctx, "ledger listening", "addr", cfg.HTTPAddr, "env", cfg.AppEnv, "nats_enabled", js != nil,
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

// runRecon executes one reconciliation and exits: `ledgerd recon [--full]`.
func runRecon(args []string) error {
	full := false
	for _, arg := range args {
		if arg == "--full" || arg == "-full" {
			full = true
			continue
		}
		return fmt.Errorf("recon: unknown argument %q", arg)
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if cfg.TransferDatabaseURL == "" {
		return errors.New("recon: TRANSFER_DATABASE_URL is required")
	}
	log, err := logger.New(os.Stdout, cfg.LogLevel)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ledgerPool, err := pgxpool.New(ctx, cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("db pool: %w", err)
	}
	defer ledgerPool.Close()
	transferPool, err := pgxpool.New(ctx, cfg.TransferDatabaseURL)
	if err != nil {
		return fmt.Errorf("transfer db pool: %w", err)
	}
	defer transferPool.Close()

	rec := app.NewReconciler(postgres.New(ledgerPool), postgres.NewTransferReader(transferPool))
	res, err := rec.Run(ctx, full)
	if err != nil {
		return err
	}
	total := int64(0)
	for _, check := range app.InvariantChecks {
		total += res.Checks[check]
		_, _ = fmt.Fprintf(os.Stdout, "%s=%d\n", check, res.Checks[check])
	}
	_, _ = fmt.Fprintf(os.Stdout, "%s=%d\n", app.CheckDanglingTransfer, res.Checks[app.CheckDanglingTransfer])
	log.InfoContext(ctx, "reconciliation complete", "mode", res.Mode, "invariant_mismatches", total)
	if total > 0 {
		return fmt.Errorf("recon: %d invariant mismatches", total)
	}
	return nil
}
