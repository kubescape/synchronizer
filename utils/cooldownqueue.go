package utils

import (
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/kubescape/node-agent/pkg/cooldownqueue"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

const (
	defaultExpiration = 5 * time.Second
	evictionInterval  = 1 * time.Second
)

// CooldownQueue is a queue that lets clients put events into it with a cooldown.
//
// When a client puts an event into a queue, it waits for a cooldown period before
// the event is forwarded to the consumer. If an event for the same key is put into
// the queue again before the cooldown period is over, the event is overridden and
// the cooldown period is reset. The cooldown itself is node-agent's generic
// CooldownQueue.
//
// The exception is a Deleted event that arrives while an Added or Modified event for
// the same key is still pending: the pending event is forwarded at once, as Modified
// so that the consumer sends the full object, and the Deleted event then waits its
// own cooldown. Otherwise an object created and deleted within one cooldown period
// would only ever be seen by the consumer as a deletion.
//
// Every send to the consumer waits until the consumer reads the event or the queue
// is stopped; no event is dropped while the queue is running.
//
// A queue that is discarded without Stop is stopped once it becomes unreachable,
// so its relay goroutines and cache are released too.
type CooldownQueue struct {
	stopper *queueStopper
	state   *cooldownQueueState
	// public channel for reading events
	ResultChan <-chan watch.Event
}

// queueStopper stops a queue. It is shared by Stop and by the cleanup that runs
// once the CooldownQueue is unreachable, so it must not reference the
// CooldownQueue.
type queueStopper struct {
	once  sync.Once
	queue *cooldownqueue.CooldownQueue[queuedEvent]
	state *cooldownQueueState
}

type cooldownQueueState struct {
	// mu is held for reading by Enqueue and by every eviction, and for writing by
	// Stop, which closes out only once none of them is in progress.
	mu   sync.RWMutex
	done chan struct{}
	out  chan watch.Event

	// sendMu serializes sends to out and guards forwarded.
	sendMu sync.Mutex
	// forwarded holds, per key, the sequence number of an event forwarded directly
	// on delete. An eviction that the cache had already taken out before that
	// forward, and has not delivered yet, carries an older or equal number and is
	// dropped. The entry is removed by the next eviction for the key, which is newer.
	forwarded map[string]uint64

	// pendingMu guards seq and pending. It is never held while sending.
	pendingMu sync.Mutex
	// seq numbers enqueued events, so that an eviction can tell it is stale.
	seq uint64
	// pending holds, per key, the last event enqueued for it. The entry is removed
	// when that event is delivered or forwarded, so it lives only as long as the
	// event's cooldown.
	pending map[string]queuedEvent
}

// queuedEvent is the value stored in the generic queue.
type queuedEvent struct {
	event watch.Event
	key   string
	seq   uint64
}

// NewCooldownQueue returns a new Cooldown Queue with the default cooldown.
func NewCooldownQueue() *CooldownQueue {
	return NewCooldownQueueWithParams(defaultExpiration, evictionInterval)
}

// NewCooldownQueueWithParams returns a new Cooldown Queue with a custom cooldown
// and eviction interval.
func NewCooldownQueueWithParams(expiration, interval time.Duration) *CooldownQueue {
	events := make(chan watch.Event)
	state := &cooldownQueueState{
		done:      make(chan struct{}),
		out:       events,
		forwarded: map[string]uint64{},
		pending:   map[string]queuedEvent{},
	}
	queue := cooldownqueue.NewCooldownQueue[queuedEvent](expiration, interval)
	// Neither relay references the CooldownQueue, so a discarded queue becomes
	// unreachable while they are still running. The cleanup then stops it: the
	// generic queue's relay returns on done and closes its result channel, which
	// ends state.relay.
	go state.relay(queue.ResultChan())
	stopper := &queueStopper{queue: queue, state: state}
	q := &CooldownQueue{stopper: stopper, state: state, ResultChan: events}
	runtime.AddCleanup(q, (*queueStopper).stop, stopper)
	return q
}

// relay delivers the evictions of the generic queue until it is stopped.
func (s *cooldownQueueState) relay(evicted <-chan queuedEvent) {
	for qe := range evicted {
		s.mu.RLock()
		if !s.closed() {
			s.emit(qe)
		}
		s.mu.RUnlock()
	}
}

// emit delivers an evicted event, unless an event of the same key at least as
// recent was already forwarded directly. The caller must hold the read lock.
func (s *cooldownQueueState) emit(qe queuedEvent) {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	s.pendingMu.Lock()
	if p, ok := s.pending[qe.key]; ok && p.seq == qe.seq {
		delete(s.pending, qe.key)
	}
	s.pendingMu.Unlock()
	if last, ok := s.forwarded[qe.key]; ok {
		if qe.seq <= last {
			return
		}
		delete(s.forwarded, qe.key)
	}
	s.send(qe.event)
}

// send waits until the consumer reads e or the queue is stopped.
// The caller must hold sendMu and the read lock.
func (s *cooldownQueueState) send(e watch.Event) {
	select {
	case <-s.done:
	case s.out <- e:
	}
}

func (s *cooldownQueueState) closed() bool {
	select {
	case <-s.done:
		return true
	default:
		return false
	}
}

// makeEventKey creates a unique key for an event from a watcher.
func makeEventKey(e watch.Event) string {
	gvk := e.Object.GetObjectKind().GroupVersionKind()
	meta := e.Object.(metav1.Object)
	return strings.Join([]string{gvk.Group, gvk.Version, gvk.Kind, meta.GetNamespace(), meta.GetName()}, "/")
}

// Closed returns true if the queue has been stopped.
func (q *CooldownQueue) Closed() bool {
	return q.state.closed()
}

// Enqueue enqueues an event in the Cooldown Queue. It does nothing once the queue
// is stopped.
func (q *CooldownQueue) Enqueue(e watch.Event) {
	s := q.state
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed() {
		return
	}
	eventKey := makeEventKey(e)
	if e.Type == watch.Deleted {
		q.forwardPending(eventKey)
	}
	s.pendingMu.Lock()
	defer s.pendingMu.Unlock()
	s.seq++
	qe := queuedEvent{event: e, key: eventKey, seq: s.seq}
	s.pending[eventKey] = qe
	// Under pendingMu, so the cache gets the events of a key in sequence order.
	q.stopper.queue.Enqueue(qe, eventKey)
}

// forwardPending forwards a pending Added or Modified event for eventKey at once,
// as Modified. The caller must hold the state read lock. Like an eviction, it
// waits until the consumer reads the event or the queue is stopped.
//
// The cache removes an expired entry before it delivers it, so an older event of
// the same key, or the pending event itself, may still be on its way to the
// consumer. Recording the forwarded sequence number lets that eviction be dropped
// instead of arriving after the forwarded event or duplicating it. The pending
// event stays in the cache until the Deleted event replaces it.
func (q *CooldownQueue) forwardPending(eventKey string) {
	s := q.state
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	s.pendingMu.Lock()
	pending, found := s.pending[eventKey]
	if found {
		delete(s.pending, eventKey)
	}
	s.pendingMu.Unlock()
	if !found || (pending.event.Type != watch.Added && pending.event.Type != watch.Modified) {
		return
	}
	s.forwarded[eventKey] = pending.seq
	// Added makes the consumer send only a checksum and fetch the object later,
	// when it is already gone; Modified sends the object held in the event.
	e := pending.event
	e.Type = watch.Modified
	s.send(e)
}

// Stop stops the queue and closes ResultChan. Events still in their cooldown are
// dropped. It is safe to call more than once and concurrently with Enqueue.
func (q *CooldownQueue) Stop() {
	q.stopper.stop()
}

func (st *queueStopper) stop() {
	st.once.Do(func() {
		s := st.state
		// Unblock a send waiting for a consumer before waiting for its read lock.
		close(s.done)
		st.queue.Stop()
		s.mu.Lock()
		defer s.mu.Unlock()
		close(s.out)
		s.sendMu.Lock()
		clear(s.forwarded)
		s.sendMu.Unlock()
		s.pendingMu.Lock()
		clear(s.pending)
		s.pendingMu.Unlock()
	})
}
