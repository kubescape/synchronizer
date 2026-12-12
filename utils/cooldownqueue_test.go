package utils

import (
	"maps"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
)

// The cache wrapper's finalizer must be able to stop its eviction goroutine.
// A callback that retains the queue also retains that wrapper, preventing GC.
// Every other goroutine the queue starts must end too, whether it is stopped or
// only discarded.
func TestCooldownQueue_DiscardReleasesEvicter(t *testing.T) {
	queueGoroutines := []string{
		"istio.io/pkg/cache.(*ttlCache).evicter(",
		"github.com/kubescape/node-agent/pkg/cooldownqueue.NewCooldownQueue[",
		"github.com/kubescape/synchronizer/utils.(*cooldownQueueState).relay(",
	}
	queueGoroutineIDs := func() map[string]bool {
		buf := make([]byte, 1<<20)
		n := runtime.Stack(buf, true)
		if n == len(buf) {
			t.Fatal("goroutine stack buffer too small")
		}
		ids := make(map[string]bool)
		for _, stack := range strings.Split(string(buf[:n]), "\n\n") {
			for _, fn := range queueGoroutines {
				if strings.Contains(stack, fn) {
					ids[strings.Fields(stack)[1]] = true
				}
			}
		}
		return ids
	}
	for _, stopped := range []bool{false, true} {
		name := "discarded"
		if stopped {
			name = "stopped"
		}
		t.Run(name, func(t *testing.T) {
			before := queueGoroutineIDs()
			q := NewCooldownQueue()
			if stopped {
				q.Enqueue(podAdded)
				q.Stop()
			}
			newIDs := func() map[string]bool {
				ids := queueGoroutineIDs()
				for id := range before {
					delete(ids, id)
				}
				return ids
			}
			// Wait until the queue's goroutines have started: the set is not
			// empty and no longer changes.
			var created map[string]bool
			assert.Eventually(t, func() bool {
				prev := newIDs()
				time.Sleep(20 * time.Millisecond)
				created = newIDs()
				return len(created) > 0 && maps.Equal(prev, created)
			}, time.Second, time.Millisecond)
			t.Logf("tracking %d goroutines started by the queue", len(created))
			runtime.KeepAlive(q)
			q = nil
			assert.Eventually(t, func() bool {
				runtime.GC()
				for id := range queueGoroutineIDs() {
					if created[id] {
						return false
					}
				}
				return true
			}, 5*time.Second, 10*time.Millisecond, "queue retained a goroutine after it was discarded")
		})
	}
}

var (
	configmap       = unstructured.Unstructured{Object: map[string]any{"kind": "ConfigMap", "metadata": map[string]any{"uid": "748ad4a8-e5ff-44da-ba94-309992c97820"}}}
	deployment      = unstructured.Unstructured{Object: map[string]any{"kind": "Deployment", "metadata": map[string]any{"uid": "6b1a0c50-277f-4aa1-a4f9-9fc278ce4fe2"}}}
	pod             = unstructured.Unstructured{Object: map[string]any{"kind": "Pod", "metadata": map[string]any{"uid": "aa5e3e8f-2da5-4c38-93c0-210d3280d10f"}}}
	deploymentAdded = watch.Event{Type: watch.Added, Object: &deployment}
	podAdded        = watch.Event{Type: watch.Added, Object: &pod}
	podModified     = watch.Event{Type: watch.Modified, Object: &pod}
)

func TestCooldownQueue_Enqueue(t *testing.T) {
	tests := []struct {
		name      string
		inEvents  []watch.Event
		outEvents []watch.Event
	}{
		{
			name:      "add pod",
			inEvents:  []watch.Event{deploymentAdded, podAdded, podModified, podModified, podModified},
			outEvents: []watch.Event{deploymentAdded, podModified},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			q := NewCooldownQueue()
			go func() {
				time.Sleep(10 * time.Second)
				q.Stop()
			}()
			for _, e := range tt.inEvents {
				time.Sleep(50 * time.Millisecond) // need to sleep to preserve order since the insertion is async
				q.Enqueue(e)
			}
			outEvents := []watch.Event{}
			for e := range q.ResultChan {
				outEvents = append(outEvents, e)
			}
			// sort outEvents to make the comparison easier
			sort.Slice(outEvents, func(i, j int) bool {
				uidI := outEvents[i].Object.(*unstructured.Unstructured).GetUID()
				uidJ := outEvents[j].Object.(*unstructured.Unstructured).GetUID()
				return uidI < uidJ
			})
			assert.Equal(t, tt.outEvents, outEvents)
		})
	}
}

// Stopping the queue while an enqueued event's cooldown is still pending
// used to panic: the TTL cache's eviction goroutine outlives Stop() and
// tries to send the evicted event on the now-closed channel.
func TestCooldownQueue_StopWhileCooldownPending(t *testing.T) {
	q := NewCooldownQueue()
	go func() {
		for range q.ResultChan { //nolint:revive // drain, nothing to assert on
		}
	}()
	q.Enqueue(podAdded)
	q.Stop()
	time.Sleep(defaultExpiration + evictionInterval + 2*time.Second)
}

// key is only based on the UID of the object
func Test_makeEventKey(t *testing.T) {
	tests := []struct {
		name string
		e    watch.Event
		want string
	}{
		{
			name: "add pod",
			e: watch.Event{
				Type:   watch.Added,
				Object: &pod,
			},
			want: "//Pod//",
		},
		{
			name: "delete deployment",
			e: watch.Event{
				Type:   watch.Deleted,
				Object: &deployment,
			},
			want: "//Deployment//",
		},
		{
			name: "modify configmap",
			e: watch.Event{
				Type:   watch.Modified,
				Object: &configmap,
			},
			want: "//ConfigMap//",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := makeEventKey(tt.e)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCooldownQueue_ConcurrentStopAndEnqueue(t *testing.T) {
	q := NewCooldownQueue()
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() { q.Enqueue(podAdded); q.Stop(); assert.True(t, q.Closed()) })
	}
	wg.Wait()
	_, open := <-q.ResultChan
	assert.False(t, open)
}

func TestCooldownQueue_StopUnblocksEviction(t *testing.T) {
	q := NewCooldownQueue()
	q.Enqueue(podAdded)
	// Leave ResultChan unread until an eviction is blocked trying to send.
	time.Sleep(defaultExpiration + 2*evictionInterval)
	stopped := make(chan struct{})
	go func() { q.Stop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("Stop blocked on an eviction without a consumer")
	}
	_, open := <-q.ResultChan
	assert.False(t, open)
}

func namedPod(name, phase string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Pod",
		"metadata":   map[string]any{"name": name, "namespace": "default"},
		"spec":       map[string]any{"containers": []any{map[string]any{"name": "job", "image": "busybox"}}},
		"status":     map[string]any{"phase": phase},
	}}
}

type timedEvent struct {
	event watch.Event
	at    time.Duration
}

// collectEvents reads ResultChan until no event arrives for the given quiet period,
// recording when each event was received relative to start.
func collectEvents(q *CooldownQueue, start time.Time, quiet time.Duration) []timedEvent {
	var got []timedEvent
	for {
		select {
		case e, ok := <-q.ResultChan:
			if !ok {
				return got
			}
			got = append(got, timedEvent{event: e, at: time.Since(start)})
		case <-time.After(quiet):
			return got
		}
	}
}

// A delete arriving while an add or update for the same object is still in its
// cooldown must not replace it: the object would never be sent, only its deletion.
// The pending event is forwarded at once as Modified (so it carries the full object)
// and the delete then waits its own cooldown.
func TestCooldownQueue_DeleteKeepsPendingEvent(t *testing.T) {
	created := namedPod("job", "Pending")
	running := namedPod("job", "Running")
	succeeded := namedPod("job", "Succeeded")
	other := namedPod("other", "Running")
	tests := []struct {
		name     string
		inEvents []watch.Event
		want     []watch.Event
		// index in want of the first event that must wait a full cooldown
		cooledFrom int
	}{
		{
			name: "added then deleted",
			inEvents: []watch.Event{
				{Type: watch.Added, Object: created},
				{Type: watch.Deleted, Object: succeeded},
			},
			want: []watch.Event{
				{Type: watch.Modified, Object: created},
				{Type: watch.Deleted, Object: succeeded},
			},
			cooledFrom: 1,
		},
		{
			name: "added, modified, then deleted",
			inEvents: []watch.Event{
				{Type: watch.Added, Object: created},
				{Type: watch.Modified, Object: running},
				{Type: watch.Deleted, Object: succeeded},
			},
			want: []watch.Event{
				{Type: watch.Modified, Object: running},
				{Type: watch.Deleted, Object: succeeded},
			},
			cooledFrom: 1,
		},
		{
			name: "modified twice collapses",
			inEvents: []watch.Event{
				{Type: watch.Modified, Object: created},
				{Type: watch.Modified, Object: running},
			},
			want:       []watch.Event{{Type: watch.Modified, Object: running}},
			cooledFrom: 0,
		},
		{
			name:       "lone delete is a single event",
			inEvents:   []watch.Event{{Type: watch.Deleted, Object: succeeded}},
			want:       []watch.Event{{Type: watch.Deleted, Object: succeeded}},
			cooledFrom: 0,
		},
		{
			name: "deleted twice is a single event",
			inEvents: []watch.Event{
				{Type: watch.Deleted, Object: running},
				{Type: watch.Deleted, Object: succeeded},
			},
			want:       []watch.Event{{Type: watch.Deleted, Object: succeeded}},
			cooledFrom: 0,
		},
		{
			name: "delete of another object leaves a pending event alone",
			inEvents: []watch.Event{
				{Type: watch.Added, Object: created},
				{Type: watch.Deleted, Object: other},
			},
			want: []watch.Event{
				{Type: watch.Added, Object: created},
				{Type: watch.Deleted, Object: other},
			},
			cooledFrom: 0,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			q := NewCooldownQueue()
			defer q.Stop()
			start := time.Now()
			// read concurrently, as the client does: forwarding a pending event
			// waits for the consumer
			collected := make(chan []timedEvent)
			go func() { collected <- collectEvents(q, start, defaultExpiration+3*evictionInterval) }()
			for _, e := range tt.inEvents {
				q.Enqueue(e)
				time.Sleep(100 * time.Millisecond)
			}
			got := <-collected
			gotEvents := make([]watch.Event, len(got))
			for i, g := range got {
				gotEvents[i] = g.event
			}
			if tt.cooledFrom == 0 {
				// order between different keys evicted on the same tick is not defined
				sort.Slice(gotEvents, func(i, j int) bool {
					return gotEvents[i].Object.(*unstructured.Unstructured).GetName() < gotEvents[j].Object.(*unstructured.Unstructured).GetName()
				})
			}
			assert.Equal(t, tt.want, gotEvents)
			for i, g := range got {
				if i < tt.cooledFrom {
					assert.Less(t, g.at, time.Second, "event %d should be forwarded at once", i)
				} else {
					assert.GreaterOrEqual(t, g.at, defaultExpiration-evictionInterval, "event %d should wait for the cooldown", i)
				}
			}
		})
	}
}

// Stop must not hang while Enqueue is forwarding a pending event nobody reads.
func TestCooldownQueue_StopUnblocksDeleteForward(t *testing.T) {
	q := NewCooldownQueue()
	q.Enqueue(watch.Event{Type: watch.Added, Object: namedPod("job", "Pending")})
	enqueued := make(chan struct{})
	go func() {
		q.Enqueue(watch.Event{Type: watch.Deleted, Object: namedPod("job", "Succeeded")})
		close(enqueued)
	}()
	time.Sleep(100 * time.Millisecond)
	stopped := make(chan struct{})
	go func() { q.Stop(); close(stopped) }()
	for _, done := range []chan struct{}{stopped, enqueued} {
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("Stop blocked on a forward without a consumer")
		}
	}
	for range q.ResultChan { //nolint:revive // drain until closed
	}
}

// An eviction already taken out of the cache but not yet delivered (waiting for
// the consumer) must not deliver an older state after a newer one was forwarded
// directly on delete. The same check drops a duplicate of the forwarded event.
func TestCooldownQueue_StaleEvictionAfterForwardIsDropped(t *testing.T) {
	q := NewCooldownQueue()
	defer q.Stop()
	v1 := watch.Event{Type: watch.Modified, Object: namedPod("job", "Pending")}
	v2 := watch.Event{Type: watch.Modified, Object: namedPod("job", "Running")}
	gone := watch.Event{Type: watch.Deleted, Object: namedPod("job", "Succeeded")}
	key := makeEventKey(v1)
	pendingFor := func() queuedEvent {
		q.state.pendingMu.Lock()
		defer q.state.pendingMu.Unlock()
		qe, found := q.state.pending[key]
		require.True(t, found)
		return qe
	}

	q.Enqueue(v1)
	// what an eviction of v1 holds after the cache gave it up, before delivering it
	stale := pendingFor()

	collected := make(chan []timedEvent)
	go func() { collected <- collectEvents(q, time.Now(), time.Second) }()
	q.Enqueue(v2)
	// an eviction of v2 racing the forward below
	duplicate := pendingFor()
	q.Enqueue(gone) // forwards v2 at once; gone waits its cooldown

	// the parked eviction resumes with v1, then the racing one with v2
	for _, late := range []queuedEvent{stale, duplicate} {
		q.state.mu.RLock()
		q.state.emit(late)
		q.state.mu.RUnlock()
	}
	got := <-collected
	events := make([]watch.Event, len(got))
	for i, g := range got {
		events[i] = g.event
	}
	assert.Equal(t, []watch.Event{v2}, events, "only the forwarded state, the delete still waits")
}

// The queue keeps an event only for its cooldown: once delivered, or forwarded
// and then deleted, nothing is left for its key.
func TestCooldownQueue_DeliveredEventsAreNotRetained(t *testing.T) {
	t.Parallel()
	q := NewCooldownQueue()
	defer q.Stop()
	// read concurrently: forwarding the pending event of c waits for the consumer
	collected := make(chan []timedEvent)
	go func() { collected <- collectEvents(q, time.Now(), defaultExpiration+3*evictionInterval) }()
	q.Enqueue(watch.Event{Type: watch.Added, Object: namedPod("a", "Running")})
	q.Enqueue(watch.Event{Type: watch.Modified, Object: namedPod("b", "Running")})
	q.Enqueue(watch.Event{Type: watch.Added, Object: namedPod("c", "Pending")})
	q.Enqueue(watch.Event{Type: watch.Deleted, Object: namedPod("c", "Succeeded")})
	got := <-collected
	assert.Len(t, got, 4)
	q.state.pendingMu.Lock()
	assert.Empty(t, q.state.pending)
	q.state.pendingMu.Unlock()
	q.state.sendMu.Lock()
	assert.Empty(t, q.state.forwarded)
	q.state.sendMu.Unlock()
}
