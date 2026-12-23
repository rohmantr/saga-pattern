package httpx

import (
	"context"
	"net/http"

	"github.com/google/uuid"
)

type devIdentityKey struct{}

// DevIdentity trusts the given header only in the dev profile.
//
// TODO(BND-039): replace with the gateway's verified JWT identity.
func DevIdentity(header string, enabled bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !enabled {
				WriteProblem(w, r, http.StatusUnauthorized, "UNAUTHENTICATED",
					"JWT identity is wired in M8; dev header is disabled outside APP_ENV=dev.")
				return
			}
			id, err := uuid.Parse(r.Header.Get(header))
			if err != nil {
				WriteProblem(w, r, http.StatusUnauthorized, "INVALID_IDENTITY", header+" must be a UUID.")
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), devIdentityKey{}, id)))
		})
	}
}

// IdentityFrom returns the UUID DevIdentity put in the context.
func IdentityFrom(ctx context.Context) (uuid.UUID, bool) {
	id, ok := ctx.Value(devIdentityKey{}).(uuid.UUID)
	return id, ok
}
