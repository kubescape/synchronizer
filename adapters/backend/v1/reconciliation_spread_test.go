package backend

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/kubescape/synchronizer/config"
	"github.com/kubescape/synchronizer/domain"
	"github.com/kubescape/synchronizer/messaging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReconciliationSpreadOffset(t *testing.T) {
	tests := []struct {
		name     string
		spread   time.Duration
		wantZero bool
	}{
		{name: "disabled", spread: 0, wantZero: true},
		{name: "negative", spread: -time.Minute, wantZero: true},
		{name: "below one second", spread: 500 * time.Millisecond, wantZero: true},
		{name: "one second", spread: time.Second, wantZero: true},
		{name: "one minute", spread: time.Minute},
		{name: "thirty minutes", spread: 30 * time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			distinct := map[time.Duration]struct{}{}
			for i := range 500 {
				account, cluster := fmt.Sprintf("account-%d", i%7), fmt.Sprintf("cluster-%d", i)
				offset := reconciliationSpreadOffset(account, cluster, tt.spread)
				assert.Equal(t, offset, reconciliationSpreadOffset(account, cluster, tt.spread), "stable for the same cluster")
				assert.Zero(t, offset%time.Second, "whole seconds")
				if tt.wantZero {
					assert.Zero(t, offset)
					continue
				}
				assert.GreaterOrEqual(t, offset, time.Duration(0))
				assert.Less(t, offset, tt.spread)
				distinct[offset] = struct{}{}
			}
			if !tt.wantZero {
				assert.Greater(t, len(distinct), 30, "clusters do not share a few offsets")
			}
		})
	}

	// the account and the cluster are hashed as two fields, not as one string
	assert.NotEqual(t,
		reconciliationSpreadOffset("ab", "c", 24*time.Hour),
		reconciliationSpreadOffset("a", "bc", 24*time.Hour))
}

func TestReconciliationSpreadOffsetIsUniform(t *testing.T) {
	const (
		clusters = 5000
		spread   = 30 * time.Minute
	)
	perMinute := make([]int, int(spread/time.Minute))
	for i := range clusters {
		// realistic identifiers: many clusters share an account and a name prefix
		account := fmt.Sprintf("0b8f2d4e-1c3a-4e5f-9a7b-%012d", i%400)
		offset := reconciliationSpreadOffset(account, fmt.Sprintf("prod-eks-%d", i), spread)
		perMinute[int(offset/time.Minute)]++
	}
	mean := clusters / len(perMinute)
	for minute, count := range perMinute {
		assert.Greater(t, count, mean/2, "minute %d", minute)
		assert.Less(t, count, mean*3/2, "minute %d", minute)
	}
}

func spreadClientContext(account, cluster string) context.Context {
	return context.WithValue(context.Background(), domain.ContextKeyClientIdentifier, domain.ClientIdentifier{
		Account: account, Cluster: cluster, ConnectionId: "first",
		ConnectionTime: time.Now(), SyncVersion: "v0.0.57",
	})
}

// requestTimes returns when a request was produced for each cluster, keyed by
// "account/cluster", from both single-client and batch messages.
func requestTimes(t *testing.T, producer *reconciliationProducer) map[string][]time.Time {
	t.Helper()
	times := map[string][]time.Time{}
	for _, rec := range producer.requests() {
		if rec.event == messaging.MsgPropEventValueReconciliationRequestMessage {
			times[rec.id.String()] = append(times[rec.id.String()], rec.at)
			continue
		}
		var batch messaging.ReconciliationRequestMessageBatch
		require.NoError(t, json.Unmarshal(rec.payload, &batch))
		require.NotEmpty(t, batch.Requests, "an empty batch is not sent")
		for _, request := range batch.Requests {
			assert.True(t, request.ServerInitiated)
			key := domain.ClientIdentifier{Account: request.Account, Cluster: request.Cluster}.String()
			times[key] = append(times[key], rec.at)
		}
	}
	return times
}

func TestReconciliationPeriodicTaskSpread(t *testing.T) {
	const (
		interval = time.Hour
		clusters = 40
	)
	tests := []struct {
		name          string
		sendBatch     bool
		spreadSeconds int
		wantEvent     string
		wantMessages  int // 0: not checked
	}{
		{name: "batch, no spread", sendBatch: true, wantEvent: messaging.MsgPropEventValueReconciliationRequestMessageBatch, wantMessages: 1},
		{name: "batch, negative spread", sendBatch: true, spreadSeconds: -5, wantEvent: messaging.MsgPropEventValueReconciliationRequestMessageBatch, wantMessages: 1},
		{name: "single, no spread", wantEvent: messaging.MsgPropEventValueReconciliationRequestMessage, wantMessages: clusters},
		{name: "batch, spread", sendBatch: true, spreadSeconds: 1800, wantEvent: messaging.MsgPropEventValueReconciliationRequestMessageBatch},
		{name: "single, spread", spreadSeconds: 1800, wantEvent: messaging.MsgPropEventValueReconciliationRequestMessage, wantMessages: clusters},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mainCtx, cancel := context.WithCancel(context.Background())
				defer cancel()
				producer := &reconciliationProducer{}
				adapter := NewBackendAdapter(mainCtx, producer, config.Backend{
					ReconciliationTask: &config.ReconciliationTaskConfig{
						TaskIntervalSeconds: int(interval / time.Second), IntervalFromConnectionSeconds: 30,
						SendBatch: tt.sendBatch, SpreadSeconds: tt.spreadSeconds,
					},
				})
				startedAt := time.Now()
				spread := time.Duration(max(tt.spreadSeconds, 0)) * time.Second
				want := map[string]time.Time{}
				distinct := map[time.Time]struct{}{}
				for i := range clusters {
					account, cluster := fmt.Sprintf("account-%d", i%3), fmt.Sprintf("cluster-%d", i)
					ctx := spreadClientContext(account, cluster)
					defer func() { _ = adapter.Stop(ctx) }()
					adapter.RegisterCallbacks(ctx, domain.Callbacks{})
					require.NoError(t, adapter.Start(ctx))
					at := startedAt.Add(interval + reconciliationSpreadOffset(account, cluster, spread))
					want[account+"/"+cluster] = at
					distinct[at] = struct{}{}
				}

				time.Sleep(interval - time.Second)
				synctest.Wait()
				require.Empty(t, producer.requests(), "nothing before the run")

				// the whole run, and not yet the next one
				time.Sleep(spread + 2*time.Second)
				synctest.Wait()

				got := requestTimes(t, producer)
				require.Len(t, got, clusters)
				for key, at := range want {
					require.Len(t, got[key], 1, key)
					assert.Equal(t, at, got[key][0], key)
				}
				for _, rec := range producer.requests() {
					assert.Equal(t, tt.wantEvent, rec.event)
				}
				if tt.wantMessages > 0 {
					assert.Len(t, producer.requests(), tt.wantMessages)
				}
				if spread > 0 {
					assert.Greater(t, len(distinct), clusters/2, "clusters are spread, not sent together")
					if tt.sendBatch {
						assert.Len(t, producer.requests(), len(distinct), "one batch per offset")
					}
				}
			})
		})
	}
}

func TestReconciliationPeriodicTaskSpreadSkipsClosedConnections(t *testing.T) {
	const (
		interval      = time.Hour
		spreadSeconds = 1800
	)
	tests := []struct {
		name      string
		sendBatch bool
	}{
		{name: "batch", sendBatch: true},
		{name: "single"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mainCtx, cancel := context.WithCancel(context.Background())
				defer cancel()
				producer := &reconciliationProducer{}
				adapter := NewBackendAdapter(mainCtx, producer, config.Backend{
					ReconciliationTask: &config.ReconciliationTaskConfig{
						TaskIntervalSeconds: int(interval / time.Second), IntervalFromConnectionSeconds: 30,
						SendBatch: tt.sendBatch, SpreadSeconds: spreadSeconds,
					},
				})
				// two clusters with different offsets: "late" closes after the run
				// started and before its own offset
				early, late := "", ""
				for i := 0; early == "" || late == ""; i++ {
					cluster := fmt.Sprintf("cluster-%d", i)
					switch offset := reconciliationSpreadOffset("account", cluster, spreadSeconds*time.Second); {
					case offset < time.Minute && early == "":
						early = cluster
					case offset > 10*time.Minute && late == "":
						late = cluster
					}
				}
				earlyCtx, lateCtx := spreadClientContext("account", early), spreadClientContext("account", late)
				for _, ctx := range []context.Context{earlyCtx, lateCtx} {
					adapter.RegisterCallbacks(ctx, domain.Callbacks{})
					require.NoError(t, adapter.Start(ctx))
				}
				defer func() { _ = adapter.Stop(earlyCtx) }()

				time.Sleep(interval + 5*time.Minute)
				synctest.Wait()
				require.NoError(t, adapter.Stop(lateCtx))
				time.Sleep(spreadSeconds * time.Second)
				synctest.Wait()

				got := requestTimes(t, producer)
				assert.Len(t, got["account/"+early], 1)
				assert.Empty(t, got["account/"+late], "a closed connection gets no request")
			})
		})
	}
}

// clusterWithOffset returns the first "cluster-<n>" of account whose offset in a
// spread of spreadSeconds is in [from, to).
func clusterWithOffset(account string, spreadSeconds int, from, to time.Duration) string {
	for i := 0; ; i++ {
		cluster := fmt.Sprintf("cluster-%d", i)
		if offset := reconciliationSpreadOffset(account, cluster, time.Duration(spreadSeconds)*time.Second); offset >= from && offset < to {
			return cluster
		}
	}
}

func TestReconciliationPeriodicTaskSpreadStopsOnShutdown(t *testing.T) {
	const (
		interval      = time.Hour
		spreadSeconds = 1800
	)
	tests := []struct {
		name      string
		sendBatch bool
	}{
		{name: "batch", sendBatch: true},
		{name: "single"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mainCtx, cancel := context.WithCancel(context.Background())
				defer cancel()
				producer := &reconciliationProducer{}
				adapter := NewBackendAdapter(mainCtx, producer, config.Backend{
					ReconciliationTask: &config.ReconciliationTaskConfig{
						TaskIntervalSeconds: int(interval / time.Second), IntervalFromConnectionSeconds: 30,
						SendBatch: tt.sendBatch, SpreadSeconds: spreadSeconds,
					},
				})
				// "early" is sent before the shutdown, which proves the run started;
				// "late" is still pending when the server shuts down
				early := clusterWithOffset("account", spreadSeconds, 0, time.Minute)
				late := clusterWithOffset("account", spreadSeconds, 10*time.Minute, 30*time.Minute)
				for _, cluster := range []string{early, late} {
					ctx := spreadClientContext("account", cluster)
					defer func() { _ = adapter.Stop(ctx) }()
					adapter.RegisterCallbacks(ctx, domain.Callbacks{})
					require.NoError(t, adapter.Start(ctx))
				}

				time.Sleep(interval + 5*time.Minute)
				synctest.Wait()
				require.Len(t, requestTimes(t, producer)["account/"+early], 1, "the run is in progress")
				require.True(t, adapter.spreadRunActive.Load())
				cancel()
				synctest.Wait()
				assert.False(t, adapter.spreadRunActive.Load(), "the run ends at shutdown, not at its next offset")
				time.Sleep(spreadSeconds * time.Second)
				synctest.Wait()

				got := requestTimes(t, producer)
				assert.Empty(t, got["account/"+late], "nothing is sent after shutdown")
				assert.Len(t, got["account/"+early], 1)
			})
		})
	}
}

// A send that waits for the connection lock while the server shuts down must not
// send once it gets the lock.
func TestSendReconciliationRequestsAfterCancel(t *testing.T) {
	tests := []struct {
		name      string
		sendBatch bool
		cancel    bool
		want      int
	}{
		{name: "batch", sendBatch: true, want: 1},
		{name: "single", want: 1},
		{name: "batch, cancelled while waiting for the lock", sendBatch: true, cancel: true},
		{name: "single, cancelled while waiting for the lock", cancel: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mainCtx, cancel := context.WithCancel(context.Background())
			defer cancel()
			producer := &reconciliationProducer{}
			adapter := NewBackendAdapter(mainCtx, producer, config.Backend{})
			ctx := spreadClientContext("account", "cluster")
			defer func() { _ = adapter.Stop(ctx) }()
			adapter.RegisterCallbacks(ctx, domain.Callbacks{})
			require.NoError(t, adapter.Start(ctx))

			adapter.connMapMutex.RLock()
			id, ok := adapter.connectionMap["account/cluster"]
			require.True(t, ok)
			done := make(chan struct{})
			go func() {
				defer close(done)
				adapter.sendReconciliationRequests(mainCtx, &config.ReconciliationTaskConfig{SendBatch: tt.sendBatch},
					[]reconciliationTarget{{id: id}})
			}()
			// The send cannot take the lock until it is released below, so a
			// cancellation here always comes before it gets the lock.
			if tt.cancel {
				cancel()
			}
			adapter.connMapMutex.RUnlock()
			<-done

			assert.Len(t, producer.requests(), tt.want)
		})
	}
}

// Only one spread run is pending at a time: a tick that comes while the
// previous run is still sending is skipped instead of starting a second run.
func TestReconciliationPeriodicTaskSpreadSkipsOverlappingRun(t *testing.T) {
	const (
		interval      = time.Minute
		spreadSeconds = 1800 // longer than the interval
	)
	synctest.Test(t, func(t *testing.T) {
		mainCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		producer := &reconciliationProducer{}
		adapter := NewBackendAdapter(mainCtx, producer, config.Backend{
			ReconciliationTask: &config.ReconciliationTaskConfig{
				TaskIntervalSeconds: int(interval / time.Second), IntervalFromConnectionSeconds: 30,
				SendBatch: true, SpreadSeconds: spreadSeconds,
			},
		})
		// a single cluster: a run lasts until its offset
		cluster := clusterWithOffset("account", spreadSeconds, 10*time.Minute, 20*time.Minute)
		offset := reconciliationSpreadOffset("account", cluster, spreadSeconds*time.Second)
		ctx := spreadClientContext("account", cluster)
		defer func() { _ = adapter.Stop(ctx) }()
		adapter.RegisterCallbacks(ctx, domain.Callbacks{})
		require.NoError(t, adapter.Start(ctx))

		// the first run starts at the first tick and sends at its offset; the
		// ticks before that are skipped. Two more ticks pass after it.
		time.Sleep(interval + offset + 2*interval + time.Second)
		synctest.Wait()
		got := requestTimes(t, producer)["account/"+cluster]
		require.Len(t, got, 1, "the ticks during the run did not start runs of their own")

		// a tick after the run ended starts the next run
		time.Sleep(offset + interval)
		synctest.Wait()
		assert.Len(t, requestTimes(t, producer)["account/"+cluster], 2)
	})
}

// The request after connecting is for a cluster that just connected, so the
// spread of the periodic run does not apply to it.
func TestReconciliationAfterConnectIsNotSpread(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mainCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		producer := &reconciliationProducer{}
		adapter := NewBackendAdapter(mainCtx, producer, config.Backend{
			ReconciliationTask: &config.ReconciliationTaskConfig{
				ReconcileAfterConnectSeconds: 10, TaskIntervalSeconds: 3600,
				IntervalFromConnectionSeconds: 30, SendBatch: true, SpreadSeconds: 1800,
			},
		})
		// a cluster whose place in a periodic run is late
		cluster := ""
		for i := 0; cluster == ""; i++ {
			if c := fmt.Sprintf("cluster-%d", i); reconciliationSpreadOffset("account", c, 1800*time.Second) > 10*time.Minute {
				cluster = c
			}
		}
		ctx := spreadClientContext("account", cluster)
		startedAt := time.Now()
		defer func() { _ = adapter.Stop(ctx) }()
		adapter.RegisterCallbacks(ctx, domain.Callbacks{})
		require.NoError(t, adapter.Start(ctx))
		time.Sleep(13 * time.Second)
		synctest.Wait()

		requests := producer.requests()
		require.Len(t, requests, 1)
		assert.Equal(t, messaging.MsgPropEventValueReconciliationRequestMessage, requests[0].event)
		assert.LessOrEqual(t, requests[0].at.Sub(startedAt), 12*time.Second, "delay plus up to 20% jitter")
	})
}

func TestReconciliationSpread(t *testing.T) {
	tests := []struct {
		name          string
		spreadSeconds int
		want          time.Duration
	}{
		{name: "zero", spreadSeconds: 0, want: 0},
		{name: "negative", spreadSeconds: -1, want: 0},
		{name: "thirty minutes", spreadSeconds: 1800, want: 30 * time.Minute},
		{name: "largest representable", spreadSeconds: int(maxReconciliationSpreadSeconds), want: time.Duration(maxReconciliationSpreadSeconds) * time.Second},
		{name: "too large is not spread", spreadSeconds: int(maxReconciliationSpreadSeconds) + 1, want: 0},
		{name: "overflowing value is not spread", spreadSeconds: 10_000_000_000, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := reconciliationSpread(tt.spreadSeconds)
			assert.Equal(t, tt.want, got)
			assert.GreaterOrEqual(t, got, time.Duration(0))
		})
	}
}

func TestReconciliationSpreadConfig(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want int
	}{
		{name: "omitted", raw: `{"backend":{"reconciliationTaskConfig":{"sendBatch":true}}}`, want: 0},
		{name: "set", raw: `{"backend":{"reconciliationTaskConfig":{"spreadSeconds":1800}}}`, want: 1800},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := loadReconciliationConfig(t, tt.raw)
			require.NotNil(t, cfg.ReconciliationTask)
			assert.Equal(t, tt.want, cfg.ReconciliationTask.SpreadSeconds)
		})
	}
}
