package httpapi

import (
	"context"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/rohmantr/saga-pattern/pkg/httpx"
)

// New builds the health and readiness endpoints; /metrics is mounted by main.
func New(ready func(context.Context) error) http.Handler {
	r := chi.NewRouter()
	r.Use(httpx.RequestID)
	r.Get("/healthz", httpx.Healthz)
	r.Get("/readyz", httpx.Readyz(ready).ServeHTTP)
	return r
}
