package incluster

// The tests in this file use only what main already has, so the same file runs against
// main and against this change:
//
//	go test -count=1 -v -run TestStorageWatchGap ./adapters/incluster/v1/

import (
	"context"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/kubescape/storage/pkg/apis/softwarecomposition/v1beta1"
	storagefake "github.com/kubescape/storage/pkg/generated/clientset/versioned/fake"
	"github.com/kubescape/synchronizer/domain"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	k8sErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	k8stesting "k8s.io/client-go/testing"
)

// fakeStorage behaves like the storage server towards a watch: a plain watch only gets
// the writes made after it was opened, whatever resourceVersion it asks for, and a watch
// with sendInitialEvents starts with the objects held, then the initial-events-end
// bookmark. beforeWatch runs as the n-th watch request arrives, before it is served.
//
// refuse makes it reject sendInitialEvents with that error, and ignoreInitialEvents makes
// it accept the option and serve a plain watch, as storage did before storage#321.
// closeAfter, if set, ends every watch that long after it opened, as a proxy with a
// short idle timeout does. The first failFirst watch requests fail with failErr.
type fakeStorage struct {
	t                   *testing.T
	cs                  *storagefake.Clientset
	refuse              error
	ignoreInitialEvents bool
	closeAfter          time.Duration
	failFirst           int
	failErr             error
	beforeWatch         func(n int)

	mu      sync.Mutex
	watches int
	opts    []metav1.ListOptions
	open    []*watch.FakeWatcher
}

func newFakeStorage(t *testing.T, objs ...runtime.Object) *fakeStorage {
	s := &fakeStorage{t: t, cs: storagefake.NewSimpleClientset(objs...)} //nolint:staticcheck // SA1019: see TestCP_WatchRetry_ViaFakeStorageWatcher
	s.cs.PrependWatchReactor(cpResource, s.watch)
	return s
}

func (s *fakeStorage) watch(action k8stesting.Action) (bool, watch.Interface, error) {
	opts := action.(interface{ GetListOptions() metav1.ListOptions }).GetListOptions()
	s.mu.Lock()
	s.watches++
	n := s.watches
	s.opts = append(s.opts, opts)
	s.mu.Unlock()
	if s.beforeWatch != nil {
		s.beforeWatch(n)
	}
	if n <= s.failFirst {
		return true, nil, s.failErr
	}
	if s.refuse != nil && opts.SendInitialEvents != nil {
		return true, nil, s.refuse
	}
	w := watch.NewFakeWithChanSize(100, false)
	if opts.SendInitialEvents != nil && *opts.SendInitialEvents && !s.ignoreInitialEvents {
		for _, cp := range s.list() {
			w.Add(cp)
		}
		w.Action(watch.Bookmark, &v1beta1.ContainerProfile{ObjectMeta: metav1.ObjectMeta{
			Annotations: map[string]string{metav1.InitialEventsAnnotationKey: "true"},
		}})
	}
	s.mu.Lock()
	s.open = append(s.open, w)
	s.mu.Unlock()
	if s.closeAfter > 0 {
		time.AfterFunc(s.closeAfter, func() {
			s.mu.Lock() // not while notify sends to it
			defer s.mu.Unlock()
			if !w.IsStopped() {
				w.Stop()
			}
		})
	}
	return true, w, nil
}

func (s *fakeStorage) list() []*v1beta1.ContainerProfile {
	obj, err := s.cs.Tracker().List(cpGVR, cpGVR.GroupVersion().WithKind("ContainerProfile"), "")
	require.NoError(s.t, err)
	var cps []*v1beta1.ContainerProfile
	for i := range obj.(*v1beta1.ContainerProfileList).Items {
		cps = append(cps, &obj.(*v1beta1.ContainerProfileList).Items[i])
	}
	return cps
}

// write stores cp and sends it to the open watches, as storage does.
func (s *fakeStorage) write(cp *v1beta1.ContainerProfile) {
	_, err := s.cs.Tracker().Get(cpGVR, cp.Namespace, cp.Name)
	eventType := watch.Modified
	if k8sErrors.IsNotFound(err) {
		eventType = watch.Added
		require.NoError(s.t, s.cs.Tracker().Add(cp))
	} else {
		require.NoError(s.t, s.cs.Tracker().Update(cpGVR, cp, cp.Namespace))
	}
	s.notify(eventType, cp)
}

func (s *fakeStorage) delete(cp *v1beta1.ContainerProfile) {
	require.NoError(s.t, s.cs.Tracker().Delete(cpGVR, cp.Namespace, cp.Name))
	s.notify(watch.Deleted, cp)
}

func (s *fakeStorage) notify(eventType watch.EventType, cp *v1beta1.ContainerProfile) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, w := range s.open {
		if !w.IsStopped() { // the client may have stopped it
			w.Action(eventType, cp)
		}
	}
}

// closeWatches ends the open watches, as the API server does at its watch timeout.
func (s *fakeStorage) closeWatches() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, w := range s.open {
		w.Stop()
	}
	s.open = nil
}

func (s *fakeStorage) watchCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.watches
}

// backendLog records what the client sends to the backend.
type backendLog struct {
	mu   sync.Mutex
	sent []string
}

func (b *backendLog) add(s string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sent = append(b.sent, s)
}

func (b *backendLog) get() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	out := append([]string(nil), b.sent...)
	sort.Strings(out)
	return out
}

func (b *backendLog) reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.sent = nil
}

// startCPClient starts a client of s whose callbacks record what reaches the backend.
// configure, if given, adjusts the client before it starts.
func startCPClient(t *testing.T, s *fakeStorage, configure ...func(*Client)) *backendLog {
	c := newCPClient(s.cs.SpdxV1beta1(), newCPDynamicClient(), domain.CopyStrategy)
	for _, f := range configure {
		f(c)
	}
	log := &backendLog{}
	c.callbacks = domain.Callbacks{
		VerifyObject: func(_ context.Context, id domain.KindName, _ string) error {
			log.add("verify " + id.Name)
			return nil
		},
		DeleteObject: func(_ context.Context, id domain.KindName) error {
			log.add("delete " + id.Name)
			return nil
		},
		PutObject: func(_ context.Context, id domain.KindName, _ string, _ []byte) error {
			log.add("put " + id.Name)
			return nil
		},
	}
	// Start does not return while the queue is open; it is left running, see
	// TestCP_WatchRetry_ViaFakeStorageWatcher.
	go func() { _ = c.Start(context.Background()) }()
	return log
}

func cp(name, rv string) *v1beta1.ContainerProfile {
	p := newContainerProfile("ns1", name, rv, "sum-"+name+"-"+rv)
	p.UID = types.UID("uid-" + name)
	return p
}

// waitSent waits for the cooldown queue to deliver, then returns what reached the backend.
func waitSent(log *backendLog, want int) []string {
	deadline := time.Now().Add(15 * time.Second)
	for len(log.get()) < want && time.Now().Before(deadline) {
		time.Sleep(100 * time.Millisecond)
	}
	// anything unexpected was enqueued with what was expected, so it leaves the cooldown
	// queue with it
	time.Sleep(time.Second)
	return log.get()
}

func waitWatches(t *testing.T, s *fakeStorage, n int) {
	require.Eventually(t, func() bool { return s.watchCount() >= n }, 10*time.Second, 10*time.Millisecond)
}

// TestStorageWatchGap_WritesBetweenWatchesReachTheBackend: a create and a delete that land
// while the watch is being re-established, after the API server ended the previous one,
// must reach the backend. Storage does not send them on the new watch whatever version
// it resumes from, so they were lost until the backend's next reconciliation.
func TestStorageWatchGap_WritesBetweenWatchesReachTheBackend(t *testing.T) {
	s := newFakeStorage(t, cp("cp-a", "1"))
	s.beforeWatch = func(n int) {
		if n == 2 {
			// in the gap: no watch is open
			s.write(cp("cp-b", "1"))
			s.delete(cp("cp-a", "1"))
		}
	}
	log := startCPClient(t, s)
	waitWatches(t, s, 1)
	assert.Equal(t, []string{"verify cp-a"}, waitSent(log, 1), "startup")
	log.reset()

	s.closeWatches()
	waitWatches(t, s, 2)
	got := waitSent(log, 2)
	t.Logf("sent to the backend after the reconnect: %v", got)
	assert.Equal(t, []string{"delete cp-a", "verify cp-b"}, got)
}

// TestStorageWatchGap_ReconnectSendsOnlyChanges: the replay a reconnect starts with must not
// re-verify every object, only the ones that changed while no watch was open.
func TestStorageWatchGap_ReconnectSendsOnlyChanges(t *testing.T) {
	s := newFakeStorage(t, cp("cp-a", "1"), cp("cp-b", "1"))
	s.beforeWatch = func(n int) {
		if n == 2 {
			s.write(cp("cp-b", "2"))
		}
	}
	log := startCPClient(t, s)
	waitWatches(t, s, 1)
	assert.Equal(t, []string{"verify cp-a", "verify cp-b"}, waitSent(log, 2), "startup")
	log.reset()

	s.closeWatches()
	waitWatches(t, s, 2)
	assert.Equal(t, []string{"verify cp-b"}, waitSent(log, 1), "after the reconnect")

	// live events still go through as before
	log.reset()
	s.write(cp("cp-c", "1"))
	assert.Equal(t, []string{"verify cp-c"}, waitSent(log, 1), "live")
}
