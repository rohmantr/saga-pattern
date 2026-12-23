package httpx

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestNewServerTimeouts(t *testing.T) {
	srv := NewServer(":0", http.NotFoundHandler())
	if srv.Addr != ":0" {
		t.Errorf("addr = %q", srv.Addr)
	}
	if srv.ReadHeaderTimeout != 5*time.Second {
		t.Errorf("ReadHeaderTimeout = %s", srv.ReadHeaderTimeout)
	}
	if srv.ReadTimeout != 30*time.Second {
		t.Errorf("ReadTimeout = %s", srv.ReadTimeout)
	}
	if srv.WriteTimeout != 30*time.Second {
		t.Errorf("WriteTimeout = %s", srv.WriteTimeout)
	}
	if srv.IdleTimeout != 120*time.Second {
		t.Errorf("IdleTimeout = %s", srv.IdleTimeout)
	}
}

func TestSecurityHeaders(t *testing.T) {
	h := SecurityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusTeapot {
		t.Fatalf("status = %d", rec.Code)
	}
	want := map[string]string{
		"X-Content-Type-Options": "nosniff",
		"Referrer-Policy":        "no-referrer",
		"Cache-Control":          "no-store",
		"X-Frame-Options":        "DENY",
	}
	for k, v := range want {
		if got := rec.Header().Get(k); got != v {
			t.Errorf("%s = %q, want %q", k, got, v)
		}
	}
}

func TestDecodeJSONAccepts(t *testing.T) {
	type body struct {
		Name string `json:"name"`
	}
	var dst body
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"name":"a"}`))
	if err := DecodeJSON(rec, req, &dst, 1024); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if dst.Name != "a" {
		t.Errorf("dst = %+v", dst)
	}
}

func TestDecodeJSONRejects(t *testing.T) {
	type body struct {
		Name string `json:"name"`
	}
	cases := []struct {
		name string
		body string
		size int64
		want error
	}{
		{"empty", ``, 1024, ErrDecodeEmpty},
		{"over limit", `{"name":"` + strings.Repeat("x", 200) + `"}`, 64, ErrDecodeTooLarge},
		{"unknown field", `{"name":"a","extra":1}`, 1024, ErrDecodeUnknownField},
		{"two values", `{"name":"a"}{"name":"b"}`, 1024, ErrDecodeTrailing},
		{"trailing garbage", `{"name":"a"} x`, 1024, ErrDecodeTrailing},
		{"malformed", `{"name":`, 1024, ErrDecodeInvalid},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			var dst body
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tt.body))
			err := DecodeJSON(rec, req, &dst, tt.size)
			if !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
		})
	}
}
