package incluster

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
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apimachinery/pkg/watch"
	k8stesting "k8s.io/client-go/testing"
)

// fakeStorage behaves like the storage server towards a watch: a plain watch only gets
// the writes made after it was opened, whatever resourceVersion it asks for, and a watch
// with sendInitialEvents starts with the objects held, then the initial-events-end
// bookmark. beforeWatch runs as the n-th watch request arrives, before it is served.
type fakeStorage struct {
	t           *testing.T
	cs          *storagefake.Clientset
	refuse      error
	beforeWatch func(n int)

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
	if s.refuse != nil && opts.SendInitialEvents != nil {
		return true, nil, s.refuse
	}
	w := watch.NewFakeWithChanSize(100, false)
	if opts.SendInitialEvents != nil && *opts.SendInitialEvents {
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
		w.Action(eventType, cp)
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

func startCPClient(t *testing.T, s *fakeStorage) *backendLog {
	c := newCPClient(s.cs.SpdxV1beta1(), newCPDynamicClient(), domain.CopyStrategy)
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

// TestStorageWatch_WritesBetweenWatchesReachTheBackend: a create and a delete that land
// while the watch is being re-established, after the API server ended the previous one,
// must reach the backend. Storage does not send them on the new watch whatever version
// it resumes from, so they were lost until the backend's next reconciliation.
func TestStorageWatch_WritesBetweenWatchesReachTheBackend(t *testing.T) {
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

// TestStorageWatch_ReconnectSendsOnlyChanges: the replay a reconnect starts with must not
// re-verify every object, only the ones that changed while no watch was open.
func TestStorageWatch_ReconnectSendsOnlyChanges(t *testing.T) {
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

// TestStorageWatch_FallsBackWhenWatchListIsRefused: a storage that refuses watch lists
// gets the list then watch the client used before.
func TestStorageWatch_FallsBackWhenWatchListIsRefused(t *testing.T) {
	for name, refuse := range map[string]error{
		"invalid (storage without watch lists)": k8sErrors.NewInvalid(schema.GroupKind{Group: metav1.GroupName, Kind: "ListOptions"}, "",
			field.ErrorList{field.Forbidden(field.NewPath("sendInitialEvents"), "sendInitialEvents is forbidden for watch unless the WatchList feature gate is enabled")}),
		"method not supported (computed resource)": k8sErrors.NewMethodNotSupported(cpGVR.GroupResource(), "watch"),
	} {
		t.Run(name, func(t *testing.T) {
			s := newFakeStorage(t, cp("cp-a", "3"))
			s.refuse = refuse
			log := startCPClient(t, s)
			waitWatches(t, s, 2)
			assert.Equal(t, []string{"verify cp-a"}, waitSent(log, 1), "the list verifies existing objects")
			s.mu.Lock()
			defer s.mu.Unlock()
			assert.NotNil(t, s.opts[0].SendInitialEvents, "first asks for a watch list")
			assert.Nil(t, s.opts[1].SendInitialEvents, "then watches plainly")
			assert.Equal(t, "3", s.opts[1].ResourceVersion, "from where the list ended")
		})
	}
}

func TestStorageWatchOptionsPassValidation(t *testing.T) {
	opts := storageWatchOptions()
	assert.True(t, *opts.SendInitialEvents)
	assert.Equal(t, metav1.ResourceVersionMatchNotOlderThan, opts.ResourceVersionMatch, "required with sendInitialEvents")
	assert.True(t, opts.AllowWatchBookmarks, "storage sends the end-of-replay bookmark only when bookmarks are allowed")
	assert.Empty(t, opts.ResourceVersion, "a numeric minimum is meaningless to storage")

	resumeFrom(&opts, watch.Event{Type: watch.Added, Object: cp("cp-a", "9")})
	assert.Empty(t, opts.ResourceVersion, "a watch list does not resume from a version")
}

func TestReplayTracker(t *testing.T) {
	tr := newReplayTracker()
	end := watch.Event{Type: watch.Bookmark, Object: &v1beta1.ContainerProfile{ObjectMeta: metav1.ObjectMeta{
		Annotations: map[string]string{metav1.InitialEventsAnnotationKey: "true"},
	}}}
	names := func(events []watch.Event) []string {
		var out []string
		for _, e := range events {
			out = append(out, string(e.Type)+" "+e.Object.(metav1.Object).GetName())
		}
		sort.Strings(out)
		return out
	}
	observe := func(events ...watch.Event) []string {
		var out []watch.Event
		for _, e := range events {
			out = append(out, tr.observe(e)...)
		}
		return names(out)
	}

	tr.start()
	assert.Equal(t, []string{"ADDED a", "ADDED b", "ADDED c"}, observe(
		watch.Event{Type: watch.Added, Object: cp("a", "1")},
		watch.Event{Type: watch.Added, Object: cp("b", "1")},
		watch.Event{Type: watch.Added, Object: cp("c", "1")},
		end,
	), "first replay")
	assert.Nil(t, observe(watch.Event{Type: watch.Bookmark, Object: cp("", "5")}), "plain bookmarks are dropped")

	// a watch that ends mid-replay: nothing is deleted yet
	tr.start()
	assert.Nil(t, observe(watch.Event{Type: watch.Added, Object: cp("a", "1")}))

	recreated := cp("c", "1")
	recreated.UID = "uid-c-2"
	tr.start()
	assert.Equal(t, []string{"ADDED b", "ADDED c", "DELETED a"}, observe(
		watch.Event{Type: watch.Added, Object: cp("b", "2")}, // updated
		watch.Event{Type: watch.Added, Object: recreated},    // same version, new incarnation
		end, // a is gone
	), "second replay")
	assert.Equal(t, []string{"MODIFIED b"}, observe(watch.Event{Type: watch.Modified, Object: cp("b", "3")}), "live")
}
