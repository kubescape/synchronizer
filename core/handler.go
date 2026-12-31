package core

import (
	"context"
	"net"
	"net/http"
	"sync"

	"github.com/gobwas/ws"
	"github.com/kubescape/go-logger"
	"github.com/kubescape/go-logger/helpers"
	"github.com/kubescape/synchronizer/adapters"
	"github.com/kubescape/synchronizer/telemetry"
	"github.com/kubescape/synchronizer/utils"
	"go.opentelemetry.io/otel/propagation"
)

// ServerHandler upgrades a request to a websocket and serves a synchronizer server on it
// until the connection ends. It must run behind a middleware that puts the client
// identifier in the request context, such as the server's authentication middleware.
type ServerHandler struct {
	// NewAdapters returns the adapters of one connection. Its context carries the client
	// identifier and the connection closer. An error refuses the connection. Required.
	NewAdapters func(ctx context.Context) ([]adapters.Adapter, error)
	// WrapConn, when set, replaces the upgraded connection, for example to observe it.
	// A nil result keeps the upgraded connection. The handler closes the upgraded
	// connection itself too, so a wrapper need not forward Close.
	WrapConn func(ctx context.Context, conn net.Conn) net.Conn
	// Options configure the synchronizer server of every connection.
	Options []Option
}

// SharedAdapters serves every connection with the same adapters.
func SharedAdapters(a ...adapters.Adapter) func(context.Context) ([]adapters.Adapter, error) {
	return func(context.Context) ([]adapters.Adapter, error) { return a, nil }
}

// ServeHTTP keeps the upgrade handler alive for the connection lifetime: its context owns
// the synchronizer's writer and must not be cancelled immediately after upgrade.
func (h *ServerHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Refused before the upgrade, so that a misconfigured server answers 500 instead of panicking.
	if h.NewAdapters == nil {
		logger.L().Error("synchronizer handler has no NewAdapters")
		http.Error(w, "synchronizer handler not configured", http.StatusInternalServerError)
		return
	}
	ctx := propagation.TraceContext{}.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
	controlCtx, finish := telemetry.Default().Control(ctx, "connect")
	conn, _, _, err := ws.UpgradeHTTP(r, w)
	finish(err)
	// Keep the propagated context, but do not retain a connection-lifetime span.
	r = r.WithContext(controlCtx)
	if err != nil {
		logger.L().Error("unable to upgrade connection", helpers.Error(err))
		return
	}
	// Closing the upgraded connection, not only its wrapper, frees the socket even when
	// the wrapper does not forward Close; a leaked socket keeps a replaced client alive.
	upgraded := conn
	defer upgraded.Close()
	if h.WrapConn != nil {
		if wrapped := h.WrapConn(r.Context(), conn); wrapped != nil {
			conn = wrapped
		}
	}

	defer conn.Close()
	// The adapter ends this connection when a newer one from the same client takes
	// over, through the closer rather than the connection itself.
	var closeOnce sync.Once
	connCtx := utils.ContextWithConnectionCloser(r.Context(), func() {
		closeOnce.Do(func() {
			_ = conn.Close()
			_ = upgraded.Close()
		})
	})
	id := utils.ClientIdentifierFromContext(connCtx)
	details := []helpers.IDetails{
		helpers.String("account", id.Account),
		helpers.String("cluster", id.Cluster),
		helpers.String("connectionId", id.ConnectionId),
	}
	connAdapters, err := h.NewAdapters(connCtx)
	if err != nil {
		logger.L().Error("error during creating adapters for connection", append(details, helpers.Error(err))...)
		return
	}
	synchronizer, err := NewSynchronizerServer(connCtx, connAdapters, conn, h.Options...)
	if err != nil {
		logger.L().Error("error during creating synchronizer server instance", append(details, helpers.Error(err))...)
		return
	}
	err = synchronizer.Start(connCtx)
	if err != nil {
		logger.L().Error("error during sync, closing listener", append(details, helpers.Error(err))...)
		err := synchronizer.Stop(connCtx)
		if err != nil {
			logger.L().Error("error during sync stop", helpers.Error(err))
		}
		return
	}
}
