package incluster

import (
	"sort"
	"testing"
	"time"

	"github.com/kubescape/storage/pkg/apis/softwarecomposition/v1beta1"
	"github.com/stretchr/testify/assert"
	k8sErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apimachinery/pkg/watch"
)

// The fake storage and helpers are in watch_gap_test.go.

// TestStorageWatch_FallsBackWhenNoReplayArrives: a storage from before storage#321
// accepts sendInitialEvents and serves a plain watch, without the objects it holds or the
// bookmark that ends them. The client must not wait for them forever: the startup
// verification would be lost. It lists, then watches from where the list ended.
func TestStorageWatch_FallsBackWhenNoReplayArrives(t *testing.T) {
	s := newFakeStorage(t, cp("cp-a", "3"))
	s.ignoreInitialEvents = true
	log := startCPClient(t, s, func(c *Client) { c.watchListReplayTimeout = 300 * time.Millisecond })
	waitWatches(t, s, 2)
	assert.Equal(t, []string{"verify cp-a"}, waitSent(log, 1), "the list verifies existing objects")
	s.mu.Lock()
	assert.NotNil(t, s.opts[0].SendInitialEvents, "first asks for a watch list")
	assert.Nil(t, s.opts[1].SendInitialEvents, "then watches plainly")
	assert.Equal(t, "3", s.opts[1].ResourceVersion, "from where the list ended")
	s.mu.Unlock()

	// the plain watch it fell back to delivers live writes, and stays open
	log.reset()
	s.write(cp("cp-b", "1"))
	assert.Equal(t, []string{"verify cp-b"}, waitSent(log, 1), "live")
	assert.Equal(t, 2, s.watchCount(), "no further fallback once watching plainly")
}

// TestStorageWatch_ReplayDeadlineStopsAtTheBookmark: the deadline only covers the replay;
// a watch list that ended its replay stays open past it.
func TestStorageWatch_ReplayDeadlineStopsAtTheBookmark(t *testing.T) {
	s := newFakeStorage(t, cp("cp-a", "1"))
	log := startCPClient(t, s, func(c *Client) { c.watchListReplayTimeout = 300 * time.Millisecond })
	waitWatches(t, s, 1)
	assert.Equal(t, []string{"verify cp-a"}, waitSent(log, 1))
	assert.Equal(t, 1, s.watchCount(), "the watch list is still the only watch")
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
