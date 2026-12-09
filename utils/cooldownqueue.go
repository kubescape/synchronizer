package utils

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"istio.io/pkg/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
)

const (
	defaultExpiration = 5 * time.Second
	evictionInterval  = 1 * time.Second
)

// CooldownQueue is a queue that lets clients put events into it with a cooldown
//
// When a client puts an event into a queue, it waits for a cooldown period before
// the event is forwarded to the consumer. If and event for the same key is put into the queue
// again before the cooldown period is over, the event is overridden and the cooldown period is reset.
//
// The exception is a Deleted event that arrives while an Added or Modified event for the
// same key is still pending: the pending event is forwarded at once, as Modified so that the
// consumer sends the full object, and the Deleted event then waits its own cooldown.
// Otherwise an object created and deleted within one cooldown period would only ever be
// seen by the consumer as a deletion.
type CooldownQueue struct {
	state      *cooldownQueueState
	stopOnce   sync.Once
	seenEvents cache.ExpiringCache
	// inner channel for producing events
	innerChan chan watch.Event
	// public channel for reading events
	ResultChan <-chan watch.Event
}

// cooldownQueueState is shared with the eviction callback. It must not reference
// the queue or cache: the cache wrapper needs to become unreachable for Istio's
// finalizer to stop the eviction goroutine.
type cooldownQueueState struct {
	mu   sync.RWMutex
	done chan struct{}
	out  chan<- watch.Event
	// seq numbers enqueued events, so that an eviction can tell it is stale
	seq atomic.Uint64
	// sendMu serializes sends to out and guards forwarded
	sendMu sync.Mutex
	// forwarded holds, per key, the sequence number of an event forwarded directly
	// by Enqueue. An eviction the cache had already taken out before that forward,
	// and has not delivered yet, carries an older or equal number and is dropped.
	// The entry is removed by the next eviction for the key, which is newer.
	forwarded map[string]uint64
}

// queuedEvent is the value stored in the cache.
type queuedEvent struct {
	event watch.Event
	seq   uint64
}

// emit delivers an evicted cache value, unless an event of the same key at least as
// recent was already forwarded directly. The caller must hold the read lock.
func (s *cooldownQueueState) emit(key string, value any) {
	qe := value.(queuedEvent)
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	if last, ok := s.forwarded[key]; ok {
		if qe.seq <= last {
			return
		}
		delete(s.forwarded, key)
	}
	s.send(qe.event)
}

// send waits until the consumer reads e or the queue is stopped.
// The caller must hold sendMu.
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

// NewCooldownQueue returns a new Cooldown Queue
func NewCooldownQueue() *CooldownQueue {
	events := make(chan watch.Event)
	state := &cooldownQueueState{done: make(chan struct{}), out: events, forwarded: map[string]uint64{}}
	q := &CooldownQueue{innerChan: events, ResultChan: events, state: state}
	callback := func(key, value any) {
		state.mu.RLock()
		defer state.mu.RUnlock()
		if state.closed() {
			return
		}
		state.emit(key.(string), value)
	}
	q.seenEvents = cache.NewTTLWithCallback(defaultExpiration, evictionInterval, callback)
	return q
}

// makeEventKey creates a unique key for an event from a watcher
func makeEventKey(e watch.Event) string {
	gvk := e.Object.GetObjectKind().GroupVersionKind()
	meta := e.Object.(metav1.Object)
	return strings.Join([]string{gvk.Group, gvk.Version, gvk.Kind, meta.GetNamespace(), meta.GetName()}, "/")
}

func (q *CooldownQueue) Closed() bool {
	return q.state.closed()
}

// Enqueue enqueues an event in the Cooldown Queue
func (q *CooldownQueue) Enqueue(e watch.Event) {
	q.state.mu.RLock()
	defer q.state.mu.RUnlock()
	if q.Closed() {
		return
	}
	eventKey := makeEventKey(e)
	if e.Type == watch.Deleted {
		q.forwardPending(eventKey)
	}
	q.seenEvents.Set(eventKey, queuedEvent{event: e, seq: q.state.seq.Add(1)})
}

// forwardPending forwards a pending Added or Modified event for eventKey at once,
// as Modified. The caller must hold the state read lock. Like an eviction, it
// waits until the consumer reads the event or the queue is stopped.
//
// The cache removes an expired entry before it calls the eviction callback, so an
// older event of the same key may still be on its way to the consumer. Recording
// the forwarded sequence number lets that eviction, and a duplicate of the pending
// event expiring at the same moment, be dropped instead of arriving after it.
func (q *CooldownQueue) forwardPending(eventKey string) {
	q.state.sendMu.Lock()
	defer q.state.sendMu.Unlock()
	value, found := q.seenEvents.Get(eventKey)
	if !found {
		return
	}
	pending := value.(queuedEvent)
	if pending.event.Type != watch.Added && pending.event.Type != watch.Modified {
		return
	}
	q.seenEvents.Remove(eventKey)
	q.state.forwarded[eventKey] = pending.seq
	// Added makes the consumer send only a checksum and fetch the object later,
	// when it is already gone; Modified sends the object held in the event.
	e := pending.event
	e.Type = watch.Modified
	q.state.send(e)
}

func (q *CooldownQueue) Stop() {
	q.stopOnce.Do(func() {
		// Unblock an eviction waiting for a consumer before waiting for its read lock.
		close(q.state.done)
		q.state.mu.Lock()
		defer q.state.mu.Unlock()
		close(q.innerChan)
	})
}
