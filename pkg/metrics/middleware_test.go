package metrics_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/rohmantr/saga-pattern/pkg/metrics"
)

func TestMiddlewareLabelsByRoutePattern(t *testing.T) {
	r := chi.NewRouter()
	r.Use(metrics.Middleware("test-service"))
	r.Get("/v1/transfers/{id}", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	})

	for _, id := range []string{"a1", "b2"} {
		r.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/v1/transfers/"+id, nil))
	}

	family := gather(t)["payflow_http_request_duration_seconds"]
	if family == nil {
		t.Fatal("payflow_http_request_duration_seconds not registered")
	}
	want := map[string]string{"method": "GET", "route": "/v1/transfers/{id}", "status": "418", "service": "test-service"}
	for _, m := range family.GetMetric() {
		labels := map[string]string{}
		for _, l := range m.GetLabel() {
			labels[l.GetName()] = l.GetValue()
		}
		matched := true
		for k, v := range want {
			if labels[k] != v {
				matched = false
			}
		}
		if matched && m.GetHistogram().GetSampleCount() == 2 {
			return
		}
	}
	t.Fatalf("histogram with %v and 2 samples not found", want)
}
