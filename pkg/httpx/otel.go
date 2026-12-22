package httpx

import "net/http"

// SpanNameFormatter names an HTTP server span by method and route pattern.
// The pattern is only known after routing, so the formatter falls back to the
// method; never the raw path, which carries ids and explodes cardinality.
func SpanNameFormatter(operation string, r *http.Request) string {
	if r.Pattern != "" && r.Pattern != "/" {
		return r.Method + " " + r.Pattern
	}
	return r.Method
}
