package httpapi

import (
	"context"
	"net/http"

	"github.com/go-chi/chi/v5"

	"github.com/rohmantr/saga-pattern/pkg/httpx"
)

// New builds the M5 notification surface: health, readiness and metrics only.
func New(ready func(context.Context) error) http.Handler {
	r := chi.NewRouter()
	r.Use(httpx.RequestID)
	r.Get("/healthz", httpx.Healthz)
	r.Get("/readyz", httpx.Readyz(ready).ServeHTTP)
	return r
}
