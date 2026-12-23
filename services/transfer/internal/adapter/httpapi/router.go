package httpapi

import (
	"context"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/rohmantr/saga-pattern/pkg/httpx"
	"github.com/rohmantr/saga-pattern/pkg/metrics"
	"github.com/rohmantr/saga-pattern/services/transfer/internal/app"
)

// New builds the M2 transfer API: create plus detail, history and list reads.
// Ready is the readiness probe (pool ping).
func New(svc *app.Service, appEnv string, ready func(context.Context) error) http.Handler {
	r := chi.NewRouter()
	r.Use(httpx.RequestID)
	r.Use(metrics.Middleware("transfer-service"))
	r.Get("/healthz", httpx.Healthz)
	r.Get("/readyz", httpx.Readyz(ready).ServeHTTP)

	h := &handlers{svc: svc}
	r.Route("/v1", func(r chi.Router) {
		r.Use(devIdentity(appEnv == "dev"))
		r.Post("/transfers", h.create)
		r.Get("/transfers", h.list)
		r.Get("/transfers/{id}", h.transfer)
		r.Get("/transfers/{id}/history", h.history)
	})
	return r
}
