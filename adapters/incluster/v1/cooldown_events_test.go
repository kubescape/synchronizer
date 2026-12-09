package incluster

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/kubescape/synchronizer/domain"
	"github.com/kubescape/synchronizer/utils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

type sentMessage struct {
	event  string
	name   string
	object []byte
}

type recordingCallbacks struct {
	mu   sync.Mutex
	sent []sentMessage
}

func (r *recordingCallbacks) record(m sentMessage) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sent = append(r.sent, m)
}

func (r *recordingCallbacks) messages() []sentMessage {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]sentMessage(nil), r.sent...)
}

func (r *recordingCallbacks) callbacks() domain.Callbacks {
	return domain.Callbacks{
		DeleteObject: func(_ context.Context, id domain.KindName) error {
			r.record(sentMessage{event: "DeleteObject", name: id.Name})
			return nil
		},
		PatchObject: func(_ context.Context, id domain.KindName, _ string, patch []byte) error {
			r.record(sentMessage{event: "PatchObject", name: id.Name, object: patch})
			return nil
		},
		PutObject: func(_ context.Context, id domain.KindName, _ string, object []byte) error {
			r.record(sentMessage{event: "PutObject", name: id.Name, object: object})
			return nil
		},
		VerifyObject: func(_ context.Context, id domain.KindName, _ string) error {
			r.record(sentMessage{event: "VerifyObject", name: id.Name})
			return nil
		},
	}
}

// A pod created and deleted within one cooldown window (for example a CI job pod
// that lives a few seconds) must still reach the backend in full before its
// deletion. Before the fix only DeleteObject was sent and the pod was never stored.
func TestClient_processEvents_PodCreatedAndDeletedWithinCooldown(t *testing.T) {
	for _, strategy := range []domain.Strategy{domain.CopyStrategy, domain.PatchStrategy} {
		t.Run(string(strategy), func(t *testing.T) {
			res := schema.GroupVersionResource{Version: "v1", Resource: "pods"}
			// the pod is already gone from the API server when the events are processed
			dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
				map[schema.GroupVersionResource]string{res: "PodList"})
			rec := &recordingCallbacks{}
			c := &Client{
				dynamicClient: dyn,
				kind:          &domain.Kind{Version: "v1", Resource: "pods"},
				res:           res,
				callbacks:     rec.callbacks(),
				ShadowObjects: map[string][]byte{},
				Strategy:      strategy,
			}
			pod := func(phase string) *unstructured.Unstructured {
				return &unstructured.Unstructured{Object: map[string]any{
					"apiVersion": "v1",
					"kind":       "Pod",
					"metadata":   map[string]any{"name": "job-workflow", "namespace": "runners", "resourceVersion": "1"},
					"spec":       map[string]any{"containers": []any{map[string]any{"name": "job", "image": "busybox"}}},
					"status":     map[string]any{"phase": phase},
				}}
			}

			q := utils.NewCooldownQueue()
			done := make(chan error, 1)
			go func() { done <- c.processEvents(context.TODO(), q.ResultChan) }()
			q.Enqueue(watch.Event{Type: watch.Added, Object: pod("Pending")})
			time.Sleep(100 * time.Millisecond)
			q.Enqueue(watch.Event{Type: watch.Modified, Object: pod("Running")})
			time.Sleep(100 * time.Millisecond)
			q.Enqueue(watch.Event{Type: watch.Deleted, Object: pod("Succeeded")})

			require.Eventually(t, func() bool { return len(rec.messages()) >= 2 }, 10*time.Second, 50*time.Millisecond)
			q.Stop()
			require.NoError(t, <-done)

			sent := rec.messages()
			require.Len(t, sent, 2)
			assert.Equal(t, "PutObject", sent[0].event)
			assert.Equal(t, "job-workflow", sent[0].name)
			var stored map[string]any
			require.NoError(t, json.Unmarshal(sent[0].object, &stored))
			assert.Equal(t, "Running", stored["status"].(map[string]any)["phase"], "put carries the last state seen before the delete")
			assert.NotNil(t, stored["spec"], "put carries the full object")
			assert.Equal(t, "DeleteObject", sent[1].event)
			assert.Equal(t, "job-workflow", sent[1].name)
			assert.Empty(t, c.ShadowObjects, "the shadow copy is dropped with the object")
		})
	}
}

// The same through the watch loop: a watch delivers a pod's whole life within one
// cooldown window, and the pod is gone from the API server before anything is sent.
// A pod owned by another pod (as a CI runner's job pod can be) is synced; a pod owned
// by a ReplicaSet in the same window stays filtered out.
func TestClient_watchRetry_ShortLivedPodReachesBackend(t *testing.T) {
	res := schema.GroupVersionResource{Version: "v1", Resource: "pods"}
	dyn := fake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{res: "PodList"})
	watchers := make(chan *watch.FakeWatcher, 1)
	dyn.PrependWatchReactor("pods", func(k8stesting.Action) (bool, watch.Interface, error) {
		w := watch.NewFake()
		watchers <- w
		return true, w, nil
	})
	rec := &recordingCallbacks{}
	c := &Client{
		dynamicClient: dyn,
		kind:          &domain.Kind{Version: "v1", Resource: "pods"},
		res:           res,
		callbacks:     rec.callbacks(),
		ShadowObjects: map[string][]byte{},
		Strategy:      domain.PatchStrategy,
	}
	pod := func(name, phase string, owner map[string]any) *unstructured.Unstructured {
		p := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1",
			"kind":       "Pod",
			"metadata":   map[string]any{"name": name, "namespace": "runners", "resourceVersion": "1"},
			"spec":       map[string]any{"containers": []any{map[string]any{"name": "job", "image": "busybox"}}},
			"status":     map[string]any{"phase": phase},
		}}
		if owner != nil {
			p.Object["metadata"].(map[string]any)["ownerReferences"] = []any{owner}
		}
		return p
	}
	byRunner := map[string]any{"apiVersion": "v1", "kind": "Pod", "name": "runner", "uid": "1"}
	byReplicaSet := map[string]any{"apiVersion": "apps/v1", "kind": "ReplicaSet", "name": "web", "uid": "2"}

	q := utils.NewCooldownQueue()
	go func() { _ = c.processEvents(context.TODO(), q.ResultChan) }()
	// the goroutine is left running, see TestCP_WatchRetry_ViaFakeStorageWatcher
	go c.watchRetry(context.TODO(), metav1.ListOptions{}, q)
	var w *watch.FakeWatcher
	select {
	case w = <-watchers:
	case <-time.After(10 * time.Second):
		t.Fatal("no watch was opened")
	}
	w.Add(pod("web-1", "Pending", byReplicaSet))
	w.Add(pod("job-workflow", "Pending", byRunner))
	time.Sleep(100 * time.Millisecond)
	w.Modify(pod("web-1", "Running", byReplicaSet))
	w.Modify(pod("job-workflow", "Running", byRunner))
	time.Sleep(100 * time.Millisecond)
	w.Delete(pod("web-1", "Succeeded", byReplicaSet))
	w.Delete(pod("job-workflow", "Succeeded", byRunner))

	require.Eventually(t, func() bool { return len(rec.messages()) >= 2 }, 10*time.Second, 50*time.Millisecond)
	// nothing else arrives once the deletes are through
	time.Sleep(2 * time.Second)
	sent := rec.messages()
	require.Len(t, sent, 2)
	assert.Equal(t, "PutObject", sent[0].event)
	assert.Equal(t, "job-workflow", sent[0].name)
	var stored map[string]any
	require.NoError(t, json.Unmarshal(sent[0].object, &stored))
	assert.Equal(t, "Running", stored["status"].(map[string]any)["phase"])
	assert.Equal(t, "DeleteObject", sent[1].event)
	assert.Equal(t, "job-workflow", sent[1].name)
}
