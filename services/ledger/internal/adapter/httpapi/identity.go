package httpapi

import (
	"context"
	"net/http"

	"github.com/google/uuid"

	"github.com/rohmantr/saga-pattern/pkg/httpx"
)

const DevIdentityHeader = "X-Dev-Account-ID"

func devIdentity(enabled bool) func(http.Handler) http.Handler {
	return httpx.DevIdentity(DevIdentityHeader, enabled)
}

func identityFrom(ctx context.Context) (uuid.UUID, bool) {
	return httpx.IdentityFrom(ctx)
}
