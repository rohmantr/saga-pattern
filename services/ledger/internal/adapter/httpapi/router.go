package httpapi

import (
	"context"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/rohmantr/saga-pattern/pkg/httpx"
	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/services/ledger/internal/app"
)

// New builds the read-only M1 API. Ready is the readiness probe (pool ping).
func New(svc *app.Service, appEnv string, ready func(context.Context) error) http.Handler {
	r := chi.NewRouter()
	r.Use(httpx.RequestID)
	r.Use(metrics.Middleware("ledger-service"))
	r.Get("/healthz", httpx.Healthz)
	r.Get("/readyz", httpx.Readyz(ready).ServeHTTP)

	h := &handlers{svc: svc}
	r.Route("/v1", func(r chi.Router) {
		r.Use(devIdentity(appEnv == "dev"))
		r.Get("/accounts/{id}", h.account)
		r.Get("/accounts/{id}/entries", h.entries)
	})
	return r
}
