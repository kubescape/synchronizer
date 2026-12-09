package incluster

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/kubescape/synchronizer/domain"
	"github.com/kubescape/synchronizer/utils"
	"github.com/stretchr/testify/assert"
	k8sErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	k8stesting "k8s.io/client-go/testing"
)

// watchStatus is an error event's object as the dynamic client decodes it: an
// unstructured Status, with no resourceVersion of its own.
func watchStatus(code int64, reason metav1.StatusReason) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "Status",
		"status":     metav1.StatusFailure,
		"code":       code,
		"reason":     string(reason),
		"message":    "watch failed",
	}}
}

func testDeployment(rv string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("apps/v1")
	u.SetKind("Deployment")
	u.SetNamespace("default")
	u.SetName("a")
	u.SetResourceVersion(rv)
	return u
}

func TestResumeFromTakesTheVersionFromObjectsOnly(t *testing.T) {
	tests := []struct {
		name  string
		event watch.Event
		want  string
	}{
		{name: "added", event: watch.Event{Type: watch.Added, Object: testDeployment("5")}, want: "5"},
		{name: "modified", event: watch.Event{Type: watch.Modified, Object: testDeployment("6")}, want: "6"},
		{name: "deleted", event: watch.Event{Type: watch.Deleted, Object: testDeployment("7")}, want: "7"},
		{name: "bookmark", event: watch.Event{Type: watch.Bookmark, Object: testDeployment("8")}, want: "8"},
		{name: "error keeps the version", event: watch.Event{Type: watch.Error, Object: watchStatus(http.StatusInternalServerError, metav1.StatusReasonInternalError)}, want: "3"},
		{name: "typed error keeps the version", event: watch.Event{Type: watch.Error, Object: &metav1.Status{Status: metav1.StatusFailure, Code: http.StatusServiceUnavailable}}, want: "3"},
		{name: "expired drops it", event: watch.Event{Type: watch.Error, Object: watchStatus(http.StatusGone, metav1.StatusReasonExpired)}, want: ""},
		{name: "gone drops it", event: watch.Event{Type: watch.Error, Object: watchStatus(http.StatusGone, metav1.StatusReasonGone)}, want: ""},
		{name: "typed expired drops it", event: watch.Event{Type: watch.Error, Object: &k8sErrors.NewResourceExpired("too old resource version").ErrStatus}, want: ""},
		{name: "closed channel keeps the version", event: watch.Event{}, want: "3"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := metav1.ListOptions{ResourceVersion: "3"}
			resumeFrom(&opts, tt.event)
			assert.Equal(t, tt.want, opts.ResourceVersion)
		})
	}
}

// scriptedWatches answers each Watch call with a fresh fake watcher, or with the error
// the test armed for the next call, and records the resourceVersion the call asked to
// resume from.
type scriptedWatches struct {
	versions chan string
	watchers chan *watch.FakeWatcher
	mu       sync.Mutex
	failNext error
}

func newScriptedWatches() *scriptedWatches {
	return &scriptedWatches{versions: make(chan string, 8), watchers: make(chan *watch.FakeWatcher, 8)}
}

func (sw *scriptedWatches) failNextCall(err error) {
	sw.mu.Lock()
	defer sw.mu.Unlock()
	sw.failNext = err
}

func (sw *scriptedWatches) react(action k8stesting.Action) (bool, watch.Interface, error) {
	sw.versions <- action.(k8stesting.WatchAction).GetWatchRestrictions().ResourceVersion
	sw.mu.Lock()
	err := sw.failNext
	sw.failNext = nil
	sw.mu.Unlock()
	if err != nil {
		return true, nil, err
	}
	fw := watch.NewFake()
	sw.watchers <- fw
	return true, fw, nil
}

// failedCall waits for the version of a Watch call that was answered with an error.
func (sw *scriptedWatches) failedCall(t *testing.T) string {
	t.Helper()
	select {
	case version := <-sw.versions:
		return version
	case <-time.After(10 * time.Second):
		t.Fatal("no new watch was attempted")
	}
	return ""
}

func (sw *scriptedWatches) next(t *testing.T) (*watch.FakeWatcher, string) {
	t.Helper()
	select {
	case fw := <-sw.watchers:
		return fw, <-sw.versions
	case <-time.After(10 * time.Second):
		t.Fatal("no new watch was opened")
	}
	return nil, ""
}

func TestWatchRetryResumesWhereItLeftOff(t *testing.T) {
	dyn := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	watches := newScriptedWatches()
	dyn.PrependWatchReactor("deployments", watches.react)
	c := &Client{
		dynamicClient: dyn,
		kind:          &domain.Kind{Group: "apps", Version: "v1", Resource: "deployments"},
		res:           schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
		ShadowObjects: map[string][]byte{},
	}
	eq := utils.NewCooldownQueue()
	go func() {
		for range eq.ResultChan {
		}
	}()
	// the goroutine is left running, see TestCP_WatchRetry_ViaFakeStorageWatcher
	go c.watchRetry(context.Background(), metav1.ListOptions{}, eq)

	first, version := watches.next(t)
	assert.Equal(t, "", version)
	first.Add(testDeployment("5"))
	first.Error(watchStatus(http.StatusInternalServerError, metav1.StatusReasonInternalError))

	second, version := watches.next(t)
	assert.Equal(t, "5", version, "a server error is not a reason to replay every object")
	second.Error(watchStatus(http.StatusGone, metav1.StatusReasonExpired))

	third, version := watches.next(t)
	assert.Equal(t, "", version, "a gone version can only be followed by the current state")
	third.Add(testDeployment("9"))
	third.Stop()

	fourth, version := watches.next(t)
	assert.Equal(t, "9", version, "a closed channel resumes from the last object")
	watches.failNextCall(k8sErrors.NewResourceExpired("too old resource version"))
	fourth.Stop()

	assert.Equal(t, "9", watches.failedCall(t))
	_, version = watches.next(t)
	assert.Equal(t, "", version, "a watch request refused as expired starts over from the current state")
}
