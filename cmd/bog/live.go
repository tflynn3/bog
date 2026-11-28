package main

import (
	"context"
	"net/http"

	"bog/internal/httpapi"
	"bog/internal/wal"
)

func liveHandler(ctx context.Context, owner *wal.Log) http.Handler {
	return httpapi.NewLiveHandler(ctx, func() (httpapi.LiveSubscription, error) {
		return owner.SubscribeLive()
	})
}
