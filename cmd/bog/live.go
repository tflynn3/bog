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

func retainedLiveHandler(ctx context.Context, owner *retained) http.Handler {
	return httpapi.NewReplayLiveHandler(ctx, func() (httpapi.LiveSubscription, error) {
		queue, err := owner.wal.SubscribeLiveWithReplay()
		if err != nil {
			return nil, err
		}
		start := queue.StartOrdinal()
		return &retainedLive{owner: owner, queue: queue, next: start, through: start}, nil
	})
}
