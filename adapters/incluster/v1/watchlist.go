package incluster

import (
	"time"

	k8sErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/utils/ptr"
)

// storageWatchOptions asks storage to start every watch with the objects it holds, as
// ADDED events, followed by a bookmark marking the end of them (a watch list).
//
// Storage cannot resume a watch from a resourceVersion: it has no global revision, an
// object's version restarts at every creation, and a watch only gets the writes made
// after it was registered. A write made before a watch starts, between the startup list
// and the first watch or while a watch is being re-established, would otherwise never
// reach the backend. The replay is registered before storage lists, so nothing falls in
// between, and every watch starts from the current state instead of a version.
func storageWatchOptions() metav1.ListOptions {
	return metav1.ListOptions{
		SendInitialEvents:    ptr.To(true),
		ResourceVersionMatch: metav1.ResourceVersionMatchNotOlderThan,
		AllowWatchBookmarks:  true,
	}
}

// defaultReplayTimeout is how long a watch list may take to send the bookmark that ends
// its replay. Storage lists before it serves the watch, so the replay is ready when the
// watch starts and only has to be streamed.
const defaultReplayTimeout = time.Minute

// replayTimeout is how long a watch list may take to end its replay before the client
// assumes the server ignored sendInitialEvents and falls back to list and watch.
func (c *Client) replayTimeout() time.Duration {
	if c.watchListReplayTimeout > 0 {
		return c.watchListReplayTimeout
	}
	return defaultReplayTimeout
}

// isWatchList reports whether opts asks for a watch list.
func isWatchList(opts metav1.ListOptions) bool {
	return opts.SendInitialEvents != nil && *opts.SendInitialEvents
}

// watchListRefused reports whether err is a server refusing a watch list: a storage that
// predates them rejects the options as invalid, and a resource computed on read refuses
// the method. client-go's reflector falls back to list and watch on the same errors.
func watchListRefused(err error) bool {
	return k8sErrors.IsInvalid(err) || k8sErrors.IsBadRequest(err) || k8sErrors.IsMethodNotSupported(err)
}

// isInitialEventsEnd reports whether event is the bookmark that ends a watch list's replay.
func isInitialEventsEnd(event watch.Event) bool {
	if event.Type != watch.Bookmark {
		return false
	}
	meta, ok := event.Object.(metav1.Object)
	return ok && meta.GetAnnotations()[metav1.InitialEventsAnnotationKey] == "true"
}

// replayTracker turns the replay each watch list starts with into the changes made since
// the previous watch. It keeps the last object it saw for every name; storage sends
// metadata only, so this stays small.
//
//   - A replayed object whose uid and resourceVersion match what was last seen did not
//     change, and is dropped, so a reconnect does not re-verify every object.
//   - Any other replayed object is passed on as ADDED, which makes the backend verify its
//     checksum, as the startup list did.
//   - An object seen before and not replayed by the end of the replay was deleted while no
//     watch was open. It is passed on as DELETED, with the last object seen.
//
// A watch that ends before its replay does is replayed in full by the next one.
type replayTracker struct {
	known     map[string]runtime.Object
	unseen    map[string]struct{}
	replaying bool
}

func newReplayTracker() *replayTracker {
	return &replayTracker{known: map[string]runtime.Object{}}
}

// start is called when a watch list starts: every known object is unseen until replayed.
func (t *replayTracker) start() {
	t.unseen = make(map[string]struct{}, len(t.known))
	for key := range t.known {
		t.unseen[key] = struct{}{}
	}
	t.replaying = true
}

// observe records event and returns the events to pass on in its place.
func (t *replayTracker) observe(event watch.Event) []watch.Event {
	if event.Type == watch.Bookmark {
		if !t.replaying || !isInitialEventsEnd(event) {
			return nil
		}
		t.replaying = false
		deleted := make([]watch.Event, 0, len(t.unseen))
		for key := range t.unseen {
			deleted = append(deleted, watch.Event{Type: watch.Deleted, Object: t.known[key]})
			delete(t.known, key)
		}
		t.unseen = nil
		return deleted
	}
	meta, ok := event.Object.(metav1.Object)
	if !ok {
		return []watch.Event{event}
	}
	key := meta.GetNamespace() + "/" + meta.GetName()
	delete(t.unseen, key)
	switch event.Type {
	case watch.Deleted:
		delete(t.known, key)
	case watch.Added, watch.Modified:
		previous, found := t.known[key]
		t.known[key] = event.Object
		if t.replaying && event.Type == watch.Added && found && sameVersion(previous, meta) {
			return nil
		}
	}
	return []watch.Event{event}
}

// sameVersion reports whether previous and current are the same incarnation of an object
// at the same version. Versions restart at every creation, so the uid has to match too.
func sameVersion(previous runtime.Object, current metav1.Object) bool {
	prev, ok := previous.(metav1.Object)
	return ok && prev.GetUID() == current.GetUID() && prev.GetResourceVersion() == current.GetResourceVersion()
}
