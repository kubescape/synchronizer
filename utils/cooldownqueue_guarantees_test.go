package utils

// These tests use only the queue's exported API and the helpers in
// cooldownqueue_test.go, so the same file also runs against earlier versions of
// the queue.

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"
)

// A consumer that falls behind must still get every event: the queue waits for
// it instead of dropping events once a buffer is full.
func TestCooldownQueue_SlowConsumerGetsEveryEvent(t *testing.T) {
	t.Parallel()
	const keys = 150
	q := NewCooldownQueue()
	defer q.Stop()
	for i := range keys {
		q.Enqueue(watch.Event{Type: watch.Added, Object: namedPod(fmt.Sprintf("pod-%03d", i), "Running")})
	}
	// Read nothing until every cooldown has expired.
	time.Sleep(defaultExpiration + 3*evictionInterval)
	names := map[string]bool{}
	for _, g := range collectEvents(q, time.Now(), 2*evictionInterval) {
		names[g.event.Object.(*unstructured.Unstructured).GetName()] = true
	}
	assert.Len(t, names, keys, "every object must reach the consumer")
}

// Once an Added event has been delivered, a later delete of the object must be
// delivered alone, not preceded by the same Added again as Modified.
func TestCooldownQueue_DeliveredEventIsNotForwardedAgain(t *testing.T) {
	t.Parallel()
	q := NewCooldownQueue()
	defer q.Stop()
	created := watch.Event{Type: watch.Added, Object: namedPod("job", "Pending")}
	gone := watch.Event{Type: watch.Deleted, Object: namedPod("job", "Succeeded")}
	q.Enqueue(created)
	select {
	case e := <-q.ResultChan:
		require.Equal(t, created, e)
	case <-time.After(defaultExpiration + 3*evictionInterval):
		t.Fatal("the Added event was not delivered")
	}
	q.Enqueue(gone)
	got := collectEvents(q, time.Now(), defaultExpiration+3*evictionInterval)
	events := make([]watch.Event, len(got))
	for i, g := range got {
		events[i] = g.event
	}
	assert.Equal(t, []watch.Event{gone}, events)
}

// Enqueue after Stop must do nothing, even for a delete that would forward a
// pending event.
func TestCooldownQueue_EnqueueAfterStopIsNoop(t *testing.T) {
	t.Parallel()
	q := NewCooldownQueue()
	q.Stop()
	for range q.ResultChan { //nolint:revive // drain until closed
	}
	assert.NotPanics(t, func() {
		q.Enqueue(watch.Event{Type: watch.Added, Object: namedPod("job", "Pending")})
		q.Enqueue(watch.Event{Type: watch.Deleted, Object: namedPod("job", "Succeeded")})
	})
	assert.True(t, q.Closed())
}

// Stop racing deletes that forward pending events must neither panic nor hang.
func TestCooldownQueue_ConcurrentStopAndDeleteForward(t *testing.T) {
	t.Parallel()
	for range 20 {
		q := NewCooldownQueue()
		go func() {
			for range q.ResultChan { //nolint:revive // drain until closed
			}
		}()
		var wg sync.WaitGroup
		for i := range 20 {
			name := fmt.Sprintf("pod-%d", i)
			wg.Go(func() {
				for range 50 {
					q.Enqueue(watch.Event{Type: watch.Added, Object: namedPod(name, "Pending")})
					q.Enqueue(watch.Event{Type: watch.Deleted, Object: namedPod(name, "Succeeded")})
				}
			})
		}
		wg.Go(func() { time.Sleep(time.Millisecond); q.Stop() })
		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Stop or Enqueue hung")
		}
	}
}
