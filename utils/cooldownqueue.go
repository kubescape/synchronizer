package utils

import (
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

// CooldownQueue wraps node-agent's generic CooldownQueue for watch.Event.
// It adds special handling for Deleted events: when a Deleted event arrives
// while an Added or Modified event for the same key is still pending, the
// pending event is forwarded at once as Modified, and the Deleted event waits
// its own cooldown.
type CooldownQueue struct {
	queue      *cooldownqueue.CooldownQueue[watch.Event]
	ResultChan chan watch.Event // merged channel for consumer

	// pending holds Added/Modified events that haven't been evicted yet.
	// Used by forwardPending to find and forward them when a Deleted event arrives.
	pending sync.Map // map[string]watch.Event

	// mu protects the merged channel operations
	mu sync.Mutex
}

// NewCooldownQueue returns a new Cooldown Queue with default parameters.
func NewCooldownQueue() *CooldownQueue {
	return NewCooldownQueueWithParams(defaultExpiration, evictionInterval)
}

// NewCooldownQueueWithParams returns a new Cooldown Queue with custom parameters.
func NewCooldownQueueWithParams(expiration, interval time.Duration) *CooldownQueue {
	baseQueue := cooldownqueue.NewCooldownQueue[watch.Event](expiration, interval)

	// Buffered channel to prevent drops when mergeEvents sends faster than consumer reads
	q := &CooldownQueue{
		queue:       baseQueue,
		ResultChan:  make(chan watch.Event, 100),
	}

	// Start goroutine to merge events from base queue and direct forwards
	go q.mergeEvents(baseQueue.ResultChan())

	return q
}

// mergeEvents merges events from the base queue's ResultChan into our resultChan.
func (q *CooldownQueue) mergeEvents(baseChan <-chan watch.Event) {
	for e := range baseChan {
		q.mu.Lock()
		select {
		case q.ResultChan <- e:
		default:
			// Channel full, drop (shouldn't happen with buffered channel, but safety)
		}
		q.mu.Unlock()
	}
	// Base queue closed, close our channel too
	close(q.ResultChan)
}

// makeEventKey creates a unique key for an event from a watcher.
func makeEventKey(e watch.Event) string {
	gvk := e.Object.GetObjectKind().GroupVersionKind()
	meta := e.Object.(metav1.Object)
	return strings.Join([]string{gvk.Group, gvk.Version, gvk.Kind, meta.GetNamespace(), meta.GetName()}, "/")
}

// Closed returns true if the queue has been stopped.
func (q *CooldownQueue) Closed() bool {
	return q.queue.Closed()
}

// Enqueue enqueues an event in the Cooldown Queue.
// For Deleted events, it first forwards any pending Added/Modified event for the same key.
func (q *CooldownQueue) Enqueue(e watch.Event) {
	eventKey := makeEventKey(e)

	// Handle Deleted events: forward any pending Added/Modified for the same key
	if e.Type == watch.Deleted {
		q.forwardPending(eventKey)
	} else {
		// Track Added/Modified events for potential forwardPending
		q.pending.Store(eventKey, e)
	}

	q.queue.Enqueue(e, eventKey)
}

// forwardPending forwards a pending Added or Modified event for eventKey at once,
// as Modified. This ensures that an object created and deleted within one cooldown
// period is seen by the consumer as a modification, not just a deletion.
func (q *CooldownQueue) forwardPending(eventKey string) {
	value, found := q.pending.LoadAndDelete(eventKey)
	if !found {
		return
	}
	pending := value.(watch.Event)
	if pending.Type != watch.Added && pending.Type != watch.Modified {
		return
	}
	// Forward as Modified so the consumer sends the full object
	e := pending
	e.Type = watch.Modified
	// Send directly to our merged result channel (bypassing cooldown)
	q.mu.Lock()
	select {
	case q.ResultChan <- e:
	default:
		// Channel full or closed, drop the forwarded event
	}
	q.mu.Unlock()
}

// Stop signals the queue to shut down.
func (q *CooldownQueue) Stop() {
	q.queue.Stop()
	q.pending.Clear()
}