package backend

import (
	"cmp"
	"context"
	"encoding/json"
	"hash/fnv"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/kubescape/go-logger"
	"github.com/kubescape/go-logger/helpers"
	"github.com/kubescape/synchronizer/config"
	"github.com/kubescape/synchronizer/domain"
	"github.com/kubescape/synchronizer/messaging"
	"github.com/kubescape/synchronizer/utils"
)

type pendingReconciliation struct {
	cancel context.CancelFunc
}

// Both helpers are called with connMapMutex held, so cancellation and dispatch
// are serialized with registration, replacement and removal of a connection.
func (a *Adapter) cancelReconciliationAfterConnect(connection string) {
	if pending := a.pendingReconciliations[connection]; pending != nil {
		pending.cancel()
		delete(a.pendingReconciliations, connection)
	}
}

func (a *Adapter) scheduleReconciliationAfterConnect(ctx context.Context, client *Client) {
	id := utils.ClientIdentifierFromContext(ctx)
	connection := id.ConnectionString()
	a.cancelReconciliationAfterConnect(connection)
	seconds := a.reconcileAfterConnectSeconds
	if seconds <= 0 || !utils.IsBatchMessageSupported(id.SyncVersion) {
		return
	}
	// Leave room for the jitter when converting seconds to a duration.
	const maxSeconds = int64((1<<63 - 1) / time.Second / 6 * 5)
	if int64(seconds) > maxSeconds {
		logger.L().Warning("reconcileAfterConnectSeconds is too large; connection reconciliation is disabled")
		return
	}
	delay := time.Duration(seconds) * time.Second
	delay += time.Duration(rand.Int64N(int64(delay/5) + 1))
	waitCtx, cancel := context.WithCancel(ctx)
	pending := &pendingReconciliation{cancel: cancel}
	if a.pendingReconciliations == nil {
		a.pendingReconciliations = make(map[string]*pendingReconciliation)
	}
	a.pendingReconciliations[connection] = pending
	timer := time.NewTimer(delay)
	go func() {
		defer timer.Stop()
		defer cancel()
		select {
		case <-waitCtx.Done():
		case <-a.mainContext.Done():
		case <-timer.C:
		}

		a.connMapMutex.Lock()
		defer a.connMapMutex.Unlock()
		if a.pendingReconciliations[connection] != pending {
			return
		}
		delete(a.pendingReconciliations, connection)
		current, ok := a.connectionMap[id.String()]
		if waitCtx.Err() != nil || a.mainContext.Err() != nil || !ok || current.ConnectionString() != connection {
			return
		}
		// Keep the ownership check and enqueue under the same lock, as the periodic
		// task does. Use the connection context: cancelling the timer's context on
		// return must not cancel delivery by an asynchronous message producer.
		if err := client.SendReconciliationRequestMessage(ctx); err != nil {
			logger.L().Error("failed to send reconciliation request after connection",
				helpers.String("clientId", id.String()), helpers.Error(err))
		}
	}()
}

// reconciliationTarget is a connection picked by a periodic reconciliation run.
type reconciliationTarget struct {
	id     domain.ClientIdentifier
	offset time.Duration
}

// reconciliationSpreadOffset returns the delay of a cluster's request within a
// periodic run: a stable value in [0, spread), in whole seconds. It is a hash of
// the account and cluster, so that a cluster keeps its place from run to run
// (and its interval between runs), on every server replica.
func reconciliationSpreadOffset(account, cluster string, spread time.Duration) time.Duration {
	seconds := uint64(max(spread, 0) / time.Second)
	if seconds == 0 {
		return 0
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(account))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(cluster))
	return time.Duration(h.Sum64()%seconds) * time.Second
}

// maxReconciliationSpreadSeconds is the largest spreadSeconds that converts to a
// time.Duration without overflowing.
const maxReconciliationSpreadSeconds = int64((1<<63 - 1) / time.Second)

// reconciliationSpread converts spreadSeconds to the spread window. Zero or
// negative sends all requests at once; so does a value too large to represent,
// which is ignored with a warning rather than overflowing to a negative window.
func reconciliationSpread(spreadSeconds int) time.Duration {
	if spreadSeconds <= 0 {
		return 0
	}
	if int64(spreadSeconds) > maxReconciliationSpreadSeconds {
		logger.L().Warning("spreadSeconds is too large; the periodic reconciliation is not spread",
			helpers.Int("spreadSeconds", spreadSeconds))
		return 0
	}
	return time.Duration(spreadSeconds) * time.Second
}

// runReconciliationTask is one run of the periodic reconciliation task. It picks
// the connections to reconcile and sends their requests: all at once, or, when
// spreadSeconds is set, each at its own offset within that window. Spreading
// keeps the reconciliation traffic of all clusters from reaching the backend in
// the same minute. The requests are delayed here because the backend cannot
// delay them itself: this server reads its topic with a Pulsar reader, and the
// broker ignores a message's delivery delay for readers.
func (a *Adapter) runReconciliationTask(mainCtx context.Context, cfg *config.ReconciliationTaskConfig) {
	spread := reconciliationSpread(cfg.SpreadSeconds)
	if spread == 0 {
		// As before spreading existed: pick and send under one lock, so a
		// reconnect cannot replace a picked connection before it is sent to.
		a.connMapMutex.Lock()
		requests := a.queueReconciliationRequestsLocked(mainCtx, cfg, a.reconciliationTargetsLocked(cfg, spread))
		a.connMapMutex.Unlock()
		a.publishReconciliationBatch(mainCtx, requests)
		return
	}
	if !a.spreadRunActive.CompareAndSwap(false, true) {
		logger.L().Warning("skipping periodic reconciliation run because the previous spread run is still sending",
			helpers.Int("spreadSeconds", cfg.SpreadSeconds))
		return
	}
	targets := a.reconciliationTargets(cfg, spread)

	slices.SortStableFunc(targets, func(x, y reconciliationTarget) int {
		return cmp.Compare(x.offset, y.offset)
	})
	// A spread run does not block the ticker. Only one is pending at a time:
	// a tick that comes while the previous run is still sending is skipped (the
	// guard above), so pending work stays bounded to one run's targets.
	go func() {
		defer a.spreadRunActive.Store(false)
		startedAt := time.Now()
		for len(targets) > 0 {
			offset := targets[0].offset
			n := 1
			for n < len(targets) && targets[n].offset == offset {
				n++
			}
			timer := time.NewTimer(offset - time.Since(startedAt))
			select {
			case <-mainCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			a.sendReconciliationRequests(mainCtx, cfg, targets[:n])
			targets = targets[n:]
		}
	}()
}

// reconciliationTargets returns the connections that a periodic run reconciles.
func (a *Adapter) reconciliationTargets(cfg *config.ReconciliationTaskConfig, spread time.Duration) []reconciliationTarget {
	a.connMapMutex.RLock()
	defer a.connMapMutex.RUnlock()
	return a.reconciliationTargetsLocked(cfg, spread)
}

// reconciliationTargetsLocked is reconciliationTargets with connMapMutex held.
func (a *Adapter) reconciliationTargetsLocked(cfg *config.ReconciliationTaskConfig, spread time.Duration) []reconciliationTarget {
	logger.L().Info("running reconciliation task for connected clients", helpers.Int("clients", a.clientsMap.Len()))
	targets := make([]reconciliationTarget, 0, len(a.connectionMap))
	for _, clientId := range a.connectionMap {
		if time.Since(clientId.ConnectionTime) < time.Duration(cfg.IntervalFromConnectionSeconds)*time.Second {
			logger.L().Info("skipping reconciliation request for client because it was connected recently", helpers.Interface("clientId", clientId.String()))
			continue
		}
		if !utils.IsBatchMessageSupported(clientId.SyncVersion) {
			logger.L().Info("skipping reconciliation request for client because it does not support batch messages",
				helpers.String("version", clientId.SyncVersion),
				helpers.Interface("clientId", clientId.String()))
			continue
		}
		targets = append(targets, reconciliationTarget{
			id:     clientId,
			offset: reconciliationSpreadOffset(clientId.Account, clientId.Cluster, spread),
		})
	}
	return targets
}

// sendReconciliationRequests sends the requests of the given targets: one batch
// message when sendBatch is set, else one message per client. A target whose
// connection was closed or replaced since it was picked is skipped: its cluster
// is reconciled through its new connection. Nothing is sent once mainCtx is
// cancelled, including while this waited for the connection lock.
func (a *Adapter) sendReconciliationRequests(mainCtx context.Context, cfg *config.ReconciliationTaskConfig, targets []reconciliationTarget) {
	// As for the request after connecting, the ownership check and the enqueue
	// of a single-client message stay under the same lock.
	a.connMapMutex.Lock()
	requests := a.queueReconciliationRequestsLocked(mainCtx, cfg, targets)
	a.connMapMutex.Unlock()
	a.publishReconciliationBatch(mainCtx, requests)
}

// queueReconciliationRequestsLocked sends the single-client requests of the
// targets whose connection is still the picked one, or, with sendBatch, returns
// their requests for one batch message. connMapMutex must be held.
func (a *Adapter) queueReconciliationRequestsLocked(mainCtx context.Context, cfg *config.ReconciliationTaskConfig, targets []reconciliationTarget) []messaging.ReconciliationRequestMessage {
	var requests []messaging.ReconciliationRequestMessage
	for _, target := range targets {
		if mainCtx.Err() != nil {
			return nil
		}
		connId := target.id.String()
		current, ok := a.connectionMap[connId]
		if !ok || current.ConnectionString() != target.id.ConnectionString() {
			continue
		}
		client, ok := a.clientsMap.Load(connId)
		if !ok {
			logger.L().Error("expected to find client for reconciliation in clients map", helpers.String("clientId", target.id.String()))
			continue
		}
		if cfg.SendBatch {
			requests = append(requests, messaging.ReconciliationRequestMessage{
				Cluster:         target.id.Cluster,
				Account:         target.id.Account,
				ServerInitiated: true,
			})
			continue
		}
		if err := client.SendReconciliationRequestMessage(utils.ContextFromIdentifiers(mainCtx, target.id)); err != nil {
			logger.L().Error("failed to send reconciliation request message", helpers.String("error", err.Error()))
		} else {
			logger.L().Info("sent reconciliation request message", helpers.Interface("clientId", target.id))
		}
	}
	return requests
}

// publishReconciliationBatch publishes requests as one batch message. An empty
// batch is not sent, nor one whose run was cancelled.
func (a *Adapter) publishReconciliationBatch(mainCtx context.Context, requests []messaging.ReconciliationRequestMessage) {
	if len(requests) == 0 || mainCtx.Err() != nil {
		return
	}
	msg, err := json.Marshal(messaging.ReconciliationRequestMessageBatch{
		MsgId:    utils.NewMsgId(),
		Requests: requests,
	})
	if err != nil {
		logger.L().Error("marshal reconciliation batch message", helpers.Error(err))
		return
	}
	// encoding a large batch takes time: skip the publish if the run was
	// cancelled meanwhile
	if mainCtx.Err() != nil {
		return
	}
	if err := a.producer.ProduceMessageWithoutIdentifier(mainCtx, messaging.MsgPropEventValueReconciliationRequestMessageBatch, msg); err != nil {
		logger.L().Error("failed to send reconciliation batch request message", helpers.String("error", err.Error()))
		return
	}
	logger.L().Info("sent reconciliation batch request message", helpers.Int("batchSize", len(requests)))
}
