package core

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/kubescape/synchronizer/adapters"
	"github.com/kubescape/synchronizer/domain"
	"github.com/kubescape/synchronizer/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type lifecycleAdapter struct {
	*adapters.MockAdapter
	started chan struct{}
}

func (a *lifecycleAdapter) Start(ctx context.Context) error {
	err := a.MockAdapter.Start(ctx)
	close(a.started)
	return err
}

func newLifecycleAdapter() *lifecycleAdapter {
	return &lifecycleAdapter{MockAdapter: adapters.NewMockAdapter(false), started: make(chan struct{})}
}

// serveHandler serves h behind a stand-in for the authentication middleware and dials it;
// returned closes when the handler returns.
func serveHandler(t *testing.T, ctx context.Context, h http.Handler, id domain.ClientIdentifier) (conn net.Conn, returned chan struct{}) {
	t.Helper()
	returned = make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), domain.ContextKeyClientIdentifier, id)))
		close(returned)
	}))
	t.Cleanup(srv.Close)
	conn, _, _, err := ws.Dial(ctx, "ws"+strings.TrimPrefix(srv.URL, "http"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn, returned
}

func waitClosed(t *testing.T, ctx context.Context, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-ctx.Done():
		t.Fatal(msg)
	}
}

func TestServerHandler_KeepsWriterAlive(t *testing.T) {
	a := newLifecycleAdapter()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, returned := serveHandler(t, ctx, &ServerHandler{NewAdapters: SharedAdapters(a)}, domain.ClientIdentifier{})
	waitClosed(t, ctx, a.started, "adapter not started")
	select {
	case <-returned:
		t.Fatal("upgrade handler returned before connection closed")
	default:
	}
	callbacks, _ := a.Callbacks(ctx)
	require.True(t, callbacks.BackendAvailable(), "upgraded connection writer unavailable")
	sendCtx := context.WithValue(ctx, domain.ContextKeyClientIdentifier, domain.ClientIdentifier{})
	kind := domain.KindName{Kind: domain.KindFromString(ctx, "apps/v1/deployments"), Name: "test"}
	require.NoError(t, callbacks.PutObject(sendCtx, kind, "", []byte(`{}`)))
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, err := wsutil.ReadServerBinary(conn)
	require.NoError(t, err, "server writer failed")
	_ = conn.Close()
	waitClosed(t, ctx, returned, "handler did not exit on closed connection")
}

// The synchronizer's own client syncs through the handler.
func TestServerHandler_ServesClient(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := domain.ClientIdentifier{Account: "11111111-2222-3333-4444-555555555555", Cluster: "cluster"}
	serverAdapter := adapters.NewMockAdapter(false)
	conn, _ := serveHandler(t, ctx, &ServerHandler{NewAdapters: SharedAdapters(serverAdapter)}, id)
	clientCtx := context.WithValue(ctx, domain.ContextKeyClientIdentifier, id)
	clientAdapter := adapters.NewMockAdapter(true)
	client, err := NewSynchronizerClient(clientCtx, []adapters.Adapter{clientAdapter}, conn, func() (net.Conn, error) {
		return nil, errors.New("no reconnect in this test")
	})
	require.NoError(t, err)
	go func() {
		_ = client.Start(clientCtx)
	}()
	require.NoError(t, clientAdapter.TestCallVerifyObject(clientCtx, kindDeployment, object))
	assertResourceEventually(t, serverAdapter, kindDeployment.String(), object)
}

// Each connection gets its own adapters, whose context can end the connection.
func TestServerHandler_AdaptersPerConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	type connection struct {
		adapter *lifecycleAdapter
		id      domain.ClientIdentifier
		closer  func()
	}
	created := make(chan connection, 2)
	h := &ServerHandler{NewAdapters: func(ctx context.Context) ([]adapters.Adapter, error) {
		c := connection{adapter: newLifecycleAdapter(), id: utils.ClientIdentifierFromContext(ctx), closer: utils.ConnectionCloserFromContext(ctx)}
		created <- c
		return []adapters.Adapter{c.adapter}, nil
	}}
	conn1, returned1 := serveHandler(t, ctx, h, domain.ClientIdentifier{Cluster: "one"})
	_, returned2 := serveHandler(t, ctx, h, domain.ClientIdentifier{Cluster: "two"})
	first, second := <-created, <-created
	assert.NotSame(t, first.adapter, second.adapter)
	assert.ElementsMatch(t, []string{"one", "two"}, []string{first.id.Cluster, second.id.Cluster})
	if first.id.Cluster != "one" {
		first, second = second, first
	}
	require.NotNil(t, first.closer)
	waitClosed(t, ctx, first.adapter.started, "adapter not started")

	first.closer()
	waitClosed(t, ctx, returned1, "handler did not exit when the adapter closed the connection")
	require.NoError(t, conn1.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, err := wsutil.ReadServerBinary(conn1)
	assert.Error(t, err)
	select {
	case <-returned2:
		t.Fatal("closing one connection ended another")
	default:
	}
}

func TestServerHandler_RefusesConnectionWithoutAdapters(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h := &ServerHandler{NewAdapters: func(context.Context) ([]adapters.Adapter, error) {
		return nil, errors.New("unavailable")
	}}
	conn, returned := serveHandler(t, ctx, h, domain.ClientIdentifier{})
	waitClosed(t, ctx, returned, "handler did not refuse the connection")
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, err := wsutil.ReadServerBinary(conn)
	assert.Error(t, err)
}

type countingConn struct {
	net.Conn
	read *atomic.Int64
}

func (c countingConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.read.Add(int64(n))
	return n, err
}

// The wrapped connection sees every frame, control frames included.
func TestServerHandler_WrapsConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a := newLifecycleAdapter()
	var read atomic.Int64
	var wrappedID domain.ClientIdentifier
	h := &ServerHandler{
		NewAdapters: SharedAdapters(a),
		WrapConn: func(ctx context.Context, conn net.Conn) net.Conn {
			wrappedID = utils.ClientIdentifierFromContext(ctx)
			return countingConn{Conn: conn, read: &read}
		},
	}
	conn, returned := serveHandler(t, ctx, h, domain.ClientIdentifier{Cluster: "cluster"})
	waitClosed(t, ctx, a.started, "adapter not started")
	assert.Equal(t, "cluster", wrappedID.Cluster)
	require.NoError(t, wsutil.WriteClientMessage(conn, ws.OpPing, nil))
	assert.Eventually(t, func() bool { return read.Load() > 0 }, 2*time.Second, 10*time.Millisecond)
	_ = conn.Close()
	waitClosed(t, ctx, returned, "handler did not exit on closed connection")
}

// Options reach the synchronizer server of each connection.
func TestServerHandler_AppliesOptions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a := newLifecycleAdapter()
	conn, returned := serveHandler(t, ctx, &ServerHandler{NewAdapters: SharedAdapters(a), Options: []Option{WithMaxMessageBytes(16)}}, domain.ClientIdentifier{})
	waitClosed(t, ctx, a.started, "adapter not started")
	require.NoError(t, wsutil.WriteClientBinary(conn, []byte(strings.Repeat("x", 64))))
	waitClosed(t, ctx, returned, "handler kept a connection whose message exceeds the limit")
}

func TestServerHandler_WithoutNewAdaptersAnswers500(t *testing.T) {
	srv := httptest.NewServer(&ServerHandler{})
	t.Cleanup(srv.Close)
	resp, err := http.Get(srv.URL)
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
}

// A WrapConn that returns nil keeps the upgraded connection.
func TestServerHandler_NilWrapKeepsConnection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a := newLifecycleAdapter()
	h := &ServerHandler{
		NewAdapters: SharedAdapters(a),
		WrapConn:    func(context.Context, net.Conn) net.Conn { return nil },
	}
	conn, returned := serveHandler(t, ctx, h, domain.ClientIdentifier{})
	waitClosed(t, ctx, a.started, "adapter not started")
	_ = conn.Close()
	waitClosed(t, ctx, returned, "handler did not exit on closed connection")
}

// noCloseConn is a wrapper that does not forward Close.
type noCloseConn struct{ net.Conn }

func (noCloseConn) Close() error { return nil }

// The closer ends the connection even when the wrapper does not forward Close.
func TestServerHandler_CloserClosesUnderWrapper(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	a := newLifecycleAdapter()
	closers := make(chan func(), 1)
	h := &ServerHandler{
		NewAdapters: func(ctx context.Context) ([]adapters.Adapter, error) {
			closers <- utils.ConnectionCloserFromContext(ctx)
			return []adapters.Adapter{a}, nil
		},
		WrapConn: func(_ context.Context, conn net.Conn) net.Conn { return noCloseConn{conn} },
	}
	conn, returned := serveHandler(t, ctx, h, domain.ClientIdentifier{})
	closer := <-closers
	waitClosed(t, ctx, a.started, "adapter not started")
	closer()
	waitClosed(t, ctx, returned, "handler did not exit when the adapter closed the connection")
	require.NoError(t, conn.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, err := wsutil.ReadServerBinary(conn)
	assert.Error(t, err)
	var netErr net.Error
	assert.False(t, errors.As(err, &netErr) && netErr.Timeout(), "the socket stayed open: the read timed out")
}
