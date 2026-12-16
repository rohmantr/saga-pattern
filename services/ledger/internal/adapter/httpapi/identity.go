package httpapi

import (
	"context"
	"net/http"

	"github.com/google/uuid"
)

const DevIdentityHeader = "X-Dev-Account-ID"

type identityKey struct{}

// devIdentity trusts a header only in the dev profile.
//
// TODO(BND-039): replace with the gateway's verified JWT identity.
func devIdentity(enabled bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !enabled {
				writeProblem(w, r, http.StatusUnauthorized, "UNAUTHENTICATED",
					"JWT identity is wired in M8; dev header is disabled outside APP_ENV=dev.")
				return
			}
			id, err := uuid.Parse(r.Header.Get(DevIdentityHeader))
			if err != nil {
				writeProblem(w, r, http.StatusUnauthorized, "INVALID_IDENTITY",
					"X-Dev-Account-ID must be a UUID.")
				return
			}
			next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), identityKey{}, id)))
		})
	}
}

func identityFrom(ctx context.Context) (uuid.UUID, bool) {
	id, ok := ctx.Value(identityKey{}).(uuid.UUID)
	return id, ok
}
