package incluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/cenkalti/backoff/v4"
	"go.uber.org/multierr"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/pager"
	"k8s.io/client-go/util/retry"

	mapset "github.com/deckarep/golang-set/v2"
	jsonpatch "github.com/evanphx/json-patch"
	"github.com/kubescape/go-logger"
	"github.com/kubescape/go-logger/helpers"
	helpersv1 "github.com/kubescape/k8s-interface/instanceidhandler/v1/helpers"
	spdxv1beta1 "github.com/kubescape/storage/pkg/generated/clientset/versioned/typed/softwarecomposition/v1beta1"
	storageutils "github.com/kubescape/storage/pkg/utils"
	"github.com/kubescape/synchronizer/adapters"
	"github.com/kubescape/synchronizer/config"
	"github.com/kubescape/synchronizer/domain"
	"github.com/kubescape/synchronizer/utils"
	k8sErrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/dynamic"
)

const (
	envMultiplier                = "EVENT_MULTIPLIER"
	kubescapeCustomResourceGroup = "spdx.softwarecomposition.kubescape.io"
)

// fieldsToRemove contains fields to remove from resources fetched with the dynamic client
var (
	sbomFieldsToRemove = [][]string{{"spec", "syft", "descriptor"}, {"spec", "syft", "files"}, {"spec", "syft", "artifactRelationships"}}
	fieldsToRemove     = map[string][][]string{
		"default":   {},
		"/v1/nodes": {{"status", "conditions"}},
		"spdx.softwarecomposition.kubescape.io/v1beta1/sbomsyfts":         sbomFieldsToRemove,
		"spdx.softwarecomposition.kubescape.io/v1beta1/sbomsyftfiltereds": sbomFieldsToRemove,
	}
	// backendOwnedMetadata lists kinds the backend compiles, so its annotation and label values replace the cluster's.
	backendOwnedMetadata = map[string]bool{
		"kubescape.io/v1alpha1/sandboxpolicies": true,
	}
)

var emptyPatch = regexp.MustCompile(`\{"metadata":\{"resourceVersion":"(\d+)"\}\}`)

type BatchProcessingFunc func(context.Context, *Client, domain.BatchItems) error

// resourceVersionGetter is an interface used to get resource version from events.
type resourceVersionGetter interface {
	GetResourceVersion() string
}

type Client struct {
	namespaceFilters  *namespaceFilters
	dynamicClient     dynamic.Interface
	storageClient     spdxv1beta1.SpdxV1beta1Interface
	account           string
	cluster           string
	excludeNamespaces []string
	includeNamespaces []string
	operatorNamespace string // the namespace where the kubescape operator is running
	kind              *domain.Kind
	callbacks         domain.Callbacks
	res               schema.GroupVersionResource
	// watchListReplayTimeout overrides defaultReplayTimeout, for tests
	watchListReplayTimeout time.Duration
	// ShadowObjects is read and written by the watch goroutine (processEvents) and by the
	// message worker (DeleteObject, patchObject, reconciliation) at the same time; every
	// access goes through shadowMu.
	ShadowObjects       map[string][]byte
	shadowMu            sync.Mutex
	Strategy            domain.Strategy
	batchProcessingFunc map[domain.BatchType]BatchProcessingFunc
}

var errWatchClosed = errors.New("watch channel closed")

func (c *Client) shadowObject(key string) ([]byte, bool) {
	c.shadowMu.Lock()
	defer c.shadowMu.Unlock()
	object, ok := c.ShadowObjects[key]
	return object, ok
}

func (c *Client) storeShadowObject(key string, object []byte) {
	c.shadowMu.Lock()
	defer c.shadowMu.Unlock()
	c.ShadowObjects[key] = object
}

func (c *Client) deleteShadowObject(key string) {
	c.shadowMu.Lock()
	defer c.shadowMu.Unlock()
	delete(c.ShadowObjects, key)
}

func NewClient(dynamicClient dynamic.Interface, storageClient spdxv1beta1.SpdxV1beta1Interface, cfg config.InCluster, r config.Resource) *Client {
	res := schema.GroupVersionResource{Group: r.Group, Version: r.Version, Resource: r.Resource}
	// get event multiplier from env, defaults to 0
	multiplier, _ := strconv.Atoi(os.Getenv(envMultiplier))
	if multiplier > 0 {
		logger.L().Warning("event multiplier config detected, but it is deprecated", helpers.String("resource", res.String()), helpers.Int("multiplier", multiplier))
	}
	return &Client{
		account:           cfg.Account,
		dynamicClient:     dynamicClient,
		storageClient:     storageClient,
		excludeNamespaces: cfg.ExcludeNamespaces,
		includeNamespaces: cfg.IncludeNamespaces,
		operatorNamespace: cfg.Namespace,
		cluster:           cfg.ClusterName,
		kind: &domain.Kind{
			Group:    res.Group,
			Version:  res.Version,
			Resource: res.Resource,
		},
		res:           res,
		ShadowObjects: map[string][]byte{},
		Strategy:      r.Strategy,
		batchProcessingFunc: map[domain.BatchType]BatchProcessingFunc{
			domain.DefaultBatch:        defaultBatchProcessingFunc, // regular processing, when batch type is not set
			domain.ReconciliationBatch: reconcileBatchProcessingFunc,
		},
	}
}

var _ adapters.Client = (*Client)(nil)

func (c *Client) isNoOp() bool {
	if c.dynamicClient == nil {
		return false
	}
	_, ok := c.dynamicClient.(*NoOpDynamicClient)
	return ok
}

func (c *Client) Start(ctx context.Context) error {
	if c.isNoOp() {
		return nil
	}
	logger.L().Info("starting incluster client", helpers.String("resource", c.res.Resource))
	watchOpts := metav1.ListOptions{}
	// our storage cannot resume a watch from a resourceVersion, so every watch starts
	// with the objects it holds instead; see storageWatchOptions
	if c.res.Group == kubescapeCustomResourceGroup {
		watchOpts = storageWatchOptions()
	}
	// begin watch
	eventQueue := utils.NewCooldownQueue()
	go c.watchRetry(ctx, watchOpts, eventQueue)
	return c.processEvents(ctx, eventQueue.ResultChan)
}

func (c *Client) processEvents(ctx context.Context, events <-chan watch.Event) error {
	for event := range events {
		// skip non-objects
		d, ok := event.Object.(metav1.Object)
		if !ok {
			continue
		}

		// skip non-standalone resources
		if c.isFiltered(d) {
			continue
		}
		id := domain.KindName{
			Kind:            c.kind,
			Name:            d.GetName(),
			Namespace:       d.GetNamespace(),
			ResourceVersion: domain.ToResourceVersion(d.GetResourceVersion()),
		}

		switch {
		case event.Type == watch.Added:
			logger.L().Debug("added resource", helpers.String("id", id.String()))
			checksum, err := c.getChecksum(d)
			if err != nil {
				logger.L().Ctx(ctx).Error("cannot get checksum", helpers.Error(err), helpers.String("id", id.String()))
				continue
			}
			err = c.sendVerifyObject(ctx, id, checksum)
			if err != nil {
				logger.L().Ctx(ctx).Error("cannot handle added resource", helpers.Error(err), helpers.String("id", id.String()))
			}
		case event.Type == watch.Deleted:
			logger.L().Debug("deleted resource", helpers.String("id", id.String()))
			err := c.sendDeleteObject(ctx, id)
			if err != nil {
				logger.L().Ctx(ctx).Error("cannot handle deleted resource", helpers.Error(err), helpers.String("id", id.String()))
			}
			if c.Strategy == domain.PatchStrategy {
				// remove from known resources
				c.deleteShadowObject(id.String())
			}
		case event.Type == watch.Modified:
			logger.L().Debug("modified resource", helpers.String("id", id.String()))
			newObject, err := c.getObjectFromMeta(d)
			if err != nil {
				logger.L().Ctx(ctx).Error("cannot get object", helpers.Error(err), helpers.String("id", id.String()))
				continue
			}
			checksum, err := c.getChecksum(d)
			if err != nil {
				logger.L().Ctx(ctx).Error("cannot get checksum", helpers.Error(err), helpers.String("id", id.String()))
			}
			err = c.callPutOrPatch(ctx, id, checksum, nil, newObject)
			if err != nil {
				logger.L().Ctx(ctx).Error("cannot handle modified resource", helpers.Error(err), helpers.String("id", id.String()))
			}
		}
	}
	return nil
}

func (c *Client) IsRelated(_ context.Context, id domain.ClientIdentifier) bool {
	return c.account == id.Account && c.cluster == id.Cluster
}

func (c *Client) Stop(_ context.Context) error {
	return nil
}

func (c *Client) watchRetry(ctx context.Context, watchOpts metav1.ListOptions, eventQueue *utils.CooldownQueue) {
	exitFatal := true
	b := utils.NewBackOff(true)
	replay := newReplayTracker()
	listFirst := false
	// how much longer watch lists may stay open without ending their replay. It is shared
	// by the watches that restart before a replay ends, so a server that closes each
	// one early cannot keep the client waiting for a replay forever. Only time with a
	// watch open counts: a watch request that fails, e.g. while storage restarts, does
	// not use it up. The budget is refilled when a replay ends.
	replayBudget := c.replayTimeout()
	fallBack := func() {
		watchOpts = metav1.ListOptions{}
		listFirst = true
		b.Reset()
	}
	if err := backoff.RetryNotify(func() error {
		if listFirst {
			// for our storage, we need to list all resources and get them one by one
			// as list returns objects with empty spec
			// and a plain watch does not return existing objects
			rv, err := c.getExistingStorageObjects(ctx)
			if err != nil {
				return fmt.Errorf("get existing storage objects: %w", err)
			}
			watchOpts.ResourceVersion = rv
			listFirst = false
		}
		if isWatchList(watchOpts) && replayBudget <= 0 {
			fallBack()
			return fmt.Errorf("watch lists sent no %s bookmark within %s, falling back to list and watch",
				metav1.InitialEventsAnnotationKey, c.replayTimeout())
		}
		watcher, err := c.chooseWatcher(watchOpts)
		if err != nil {
			if k8sErrors.ReasonForError(err) == metav1.StatusReasonNotFound {
				exitFatal = false
				return backoff.Permanent(err)
			}
			if isWatchList(watchOpts) && watchListRefused(err) {
				// a storage that cannot replay its objects on a watch: list them, then
				// watch from where the list ended, as before watch lists
				fallBack()
				return fmt.Errorf("watch list refused, falling back to list and watch: %w", err)
			}
			dropGoneVersion(&watchOpts, err)
			return fmt.Errorf("client resource: %w", err)
		}
		logger.L().Info("starting watch", helpers.String("resource", c.res.Resource))
		watchList := isWatchList(watchOpts)
		// fires if the replay does not end in time; nil once it has ended
		var replayDeadline <-chan time.Time
		if watchList {
			replay.start()
			timer := time.NewTimer(replayBudget)
			defer timer.Stop()
			replayDeadline = timer.C
			opened := time.Now()
			defer func() {
				if replayDeadline != nil {
					// the watch ended before its replay did
					replayBudget -= time.Since(opened)
				}
			}()
		}
		delivered := false
		for {
			var event watch.Event
			var chanActive bool
			select {
			case event, chanActive = <-watcher.ResultChan():
			case <-replayDeadline:
				// a storage that accepts sendInitialEvents but ignores it serves a plain
				// watch: no replay, no bookmark. List, then watch from where the list
				// ended, as before watch lists.
				watcher.Stop()
				fallBack()
				return fmt.Errorf("watch lists sent no %s bookmark within %s, falling back to list and watch",
					metav1.InitialEventsAnnotationKey, c.replayTimeout())
			}
			resumeFrom(&watchOpts, event)
			if eventQueue.Closed() {
				watcher.Stop()
				return backoff.Permanent(errors.New("event queue closed"))
			}
			if !chanActive {
				// channel closed, retry
				if delivered {
					// the watch delivered events and then ended normally, e.g. at the API
					// server's watch timeout: restart it after the initial interval, not
					// after the grown one. A watch that ends with an error keeps backing off.
					b.Reset()
				}
				return errWatchClosed
			}
			if event.Type == watch.Error {
				return fmt.Errorf("watch error: %s", event.Object)
			}
			delivered = true
			if !watchList {
				if event.Type != watch.Bookmark {
					eventQueue.Enqueue(event)
				}
				continue
			}
			for _, e := range replay.observe(event) {
				eventQueue.Enqueue(e)
			}
			if replayDeadline != nil && !replay.replaying {
				replayDeadline = nil
				replayBudget = c.replayTimeout()
			}
		}
	}, b, func(err error, d time.Duration) {
		if !errors.Is(err, errWatchClosed) {
			logger.L().Ctx(ctx).Warning("watch", helpers.Error(err),
				helpers.String("resource", c.res.Resource),
				helpers.String("retry in", d.String()))
		}
	}); err != nil {
		logger.L().Ctx(ctx).Debug("giving up watch", helpers.Error(err),
			helpers.String("resource", c.res.String()))
		if exitFatal {
			os.Exit(1)
		}
	}
}

// resumeFrom records where the next watch resumes, the way client-go's RetryWatcher does
// (https://github.com/kubernetes/client-go/blob/5a0a4247921dd9e72d158aaa6c1ee124aba1da80/tools/watch/retrywatcher.go#L157):
// at the version of the last object received, or from the current state when the server
// says that version is gone. An error event carries a Status, not an object, and its
// empty version is not a place to resume: taking it restarted the watch from scratch
// after any error and replayed every object.
//
// A watch list has nothing to resume from: it starts from the current state every time.
func resumeFrom(opts *metav1.ListOptions, event watch.Event) {
	if isWatchList(*opts) {
		return
	}
	switch event.Type {
	case watch.Added, watch.Modified, watch.Deleted, watch.Bookmark:
		if metaObject, ok := event.Object.(resourceVersionGetter); ok {
			opts.ResourceVersion = metaObject.GetResourceVersion()
		}
	case watch.Error:
		dropGoneVersion(opts, k8sErrors.FromObject(event.Object))
	}
}

// dropGoneVersion forgets the resume version when err says the server no longer has it,
// whether the server said so in an event or by refusing the watch request itself.
func dropGoneVersion(opts *metav1.ListOptions, err error) {
	if k8sErrors.IsResourceExpired(err) || k8sErrors.IsGone(err) {
		opts.ResourceVersion = ""
	}
}

// isFiltered returns true if workload should be filtered out.
// filters out workloads that have a parent, unless they are in the kubescape-operator namespace
func (c *Client) isFiltered(workload metav1.Object) bool {
	if workload == nil {
		return false
	}
	if namespace := workload.GetNamespace(); namespace != "" {
		// workload is not filtered if it is in the kubescape-operator namespace
		if namespace == c.operatorNamespace {
			return false
		}
		// workload is filtered if it is in a skipped namespace
		if c.skipNamespace(namespace) {
			return true
		}
	}
	// for all other workloads, we filter out those that have a parent
	return hasParent(workload)
}

// hasParent returns true if workload has a parent
// based on https://github.com/kubescape/k8s-interface/blob/2855cc94bd7666b227ad9e5db5ca25cb895e6cee/k8sinterface/k8sdynamic.go#L219
func hasParent(workload metav1.Object) bool {
	if workload == nil {
		return false
	}
	kind := workload.(runtime.Object).GetObjectKind().GroupVersionKind().Kind
	// filter out non-controller workloads
	if !slices.Contains([]string{"Pod", "Job", "ReplicaSet"}, kind) {
		return false
	}
	// check if workload has owner
	ownerReferences := workload.GetOwnerReferences() // OwnerReferences in workload
	if len(ownerReferences) > 0 {
		return slices.Contains([]string{"apps/v1", "batch/v1", "batch/v1beta1"}, ownerReferences[0].APIVersion)
	}
	// check if workload is Pod with pod-template-hash label
	if kind == "Pod" {
		if podLabels := workload.GetLabels(); podLabels != nil {
			if podHash, ok := podLabels["pod-template-hash"]; ok && podHash != "" {
				return true
			}
		}
	}
	return false
}

func (c *Client) callPutOrPatch(ctx context.Context, id domain.KindName, checksum string, baseObject []byte, newObject []byte) error {
	if c.liveNamespaceExcluded(id.Namespace) {
		return nil
	}
	if c.Strategy == domain.PatchStrategy {
		if len(baseObject) > 0 {
			// update reference object
			c.storeShadowObject(id.String(), baseObject)
		}
		if oldObject, ok := c.shadowObject(id.String()); ok {
			// calculate patch
			patch, err := jsonpatch.CreateMergePatch(oldObject, newObject)
			if err != nil {
				return fmt.Errorf("create merge patch: %w", err)
			}
			// skip patch containing only resource version
			if emptyPatch.Match(patch) {
				return nil
			}
			// apply patch to calculate checksum on result
			mergeResult, err := jsonpatch.MergePatch(oldObject, patch)
			if err != nil {
				return fmt.Errorf("verifying patch: %w", err)
			}
			// calculate checksum
			checksum, err := storageutils.CanonicalHash(mergeResult)
			if err != nil {
				return fmt.Errorf("calculate checksum: %w", err)
			}
			sent, err := c.dispatchPatchObject(ctx, id, checksum, patch)
			if err != nil {
				return fmt.Errorf("send patch object: %w", err)
			}
			if !sent {
				return nil
			}
		} else {
			sent, err := c.dispatchPutObject(ctx, id, checksum, newObject)
			if err != nil {
				return fmt.Errorf("send put object: %w", err)
			}
			if !sent {
				return nil
			}
		}
		// add/update known resources
		c.storeShadowObject(id.String(), newObject)
	} else {
		err := c.sendPutObject(ctx, id, checksum, newObject)
		if err != nil {
			return fmt.Errorf("send put object: %w", err)
		}
	}
	return nil
}

func (c *Client) getChecksum(d metav1.Object) (string, error) {
	// fast path, we have the checksum already
	if checksum, ok := d.GetAnnotations()[helpersv1.SyncChecksumMetadataKey]; ok {
		return checksum, nil
	}
	// get the object and calculate the checksum
	object, err := c.getObjectFromMeta(d)
	if err != nil {
		return "", fmt.Errorf("get object: %w", err)
	}
	checksum, err := storageutils.CanonicalHash(object)
	if err != nil {
		return "", fmt.Errorf("calculate checksum: %w", err)
	}
	return checksum, nil
}

func (c *Client) DeleteObject(_ context.Context, id domain.KindName) error {
	if c.isNoOp() {
		return nil
	}
	if c.Strategy == domain.PatchStrategy {
		// remove from known resources
		c.deleteShadowObject(id.String())
	}
	// for delete it's probably fine to only use the dynamic client
	return c.dynamicClient.Resource(c.res).Namespace(id.Namespace).Delete(context.Background(), id.Name, metav1.DeleteOptions{})
}

func (c *Client) GetObject(ctx context.Context, id domain.KindName, baseObject []byte) error {
	if c.isNoOp() {
		return nil
	}
	if c.liveNamespaceExcluded(id.Namespace) {
		return nil
	}
	obj, err := c.getResource(id.Namespace, id.Name)
	if err != nil {
		return fmt.Errorf("get resource: %w", err)
	}
	newObject, err := c.filterAndMarshal(obj)
	if err != nil {
		return fmt.Errorf("marshal resource: %w", err)
	}
	checksum, err := c.getChecksum(obj)
	if err != nil {
		logger.L().Ctx(ctx).Warning("get object, cannot get checksum", helpers.Error(err), helpers.String("id", id.String()))
	}
	return c.callPutOrPatch(ctx, id, checksum, baseObject, newObject)
}

func (c *Client) PatchObject(ctx context.Context, id domain.KindName, checksum string, patch []byte) error {
	if c.isNoOp() {
		return nil
	}
	baseObject, err := c.patchObject(ctx, id, checksum, patch)
	if err != nil {
		logger.L().Ctx(ctx).Warning("patch object, sending get object", helpers.Error(err), helpers.String("id", id.String()))
		sent, recoveryErr := c.dispatchGetObject(ctx, id, baseObject)
		if recoveryErr != nil {
			return recoveryErr
		}
		if !sent {
			return fmt.Errorf("patch failed and recovery request was suppressed: %w", err)
		}
		return nil
	}
	return nil
}

func (c *Client) patchObject(ctx context.Context, id domain.KindName, checksum string, patch []byte) ([]byte, error) {
	if c.Strategy != domain.PatchStrategy {
		return nil, fmt.Errorf("patch strategy not enabled for resource %s", id.Kind.String())
	}
	obj, err := c.getResource(id.Namespace, id.Name)
	if err != nil {
		return nil, fmt.Errorf("get resource: %w", err)
	}
	object, err := c.filterAndMarshal(obj)
	if err != nil {
		return nil, fmt.Errorf("marshal resource: %w", err)
	}
	// apply patch
	modified, err := jsonpatch.MergePatch(object, patch)
	if err != nil {
		return object, fmt.Errorf("apply patch: %w", err)
	}
	// verify checksum
	newChecksum, err := storageutils.CanonicalHash(modified)
	if err != nil {
		return object, fmt.Errorf("calculate checksum: %w", err)
	}
	if newChecksum != checksum {
		return object, fmt.Errorf("checksum mismatch: %s != %s", newChecksum, checksum)
	}
	// update known resources
	c.storeShadowObject(id.String(), modified)
	// save object
	return object, c.PutObject(ctx, id, checksum, modified)
}

func (c *Client) PutObject(ctx context.Context, id domain.KindName, checksum string, object []byte) error {
	if c.isNoOp() {
		return nil
	}
	var obj unstructured.Unstructured
	err := obj.UnmarshalJSON(object)
	if err != nil {
		return fmt.Errorf("unmarshal object: %w", err)
	}
	// the API server refuses to create an object that has a resourceVersion, before it
	// checks whether the object exists, so clear it. The uid and creationTimestamp from
	// the cluster copy can stay: the server replaces them on create, and the update
	// below takes the whole metadata from the live object.
	obj.SetResourceVersion("")
	// use apply to create or update object, we want to overwrite existing objects
	// TODO for the moment we keep the dynamic client as we create fewer objects than we fetch
	_, err = c.dynamicClient.Resource(c.res).Namespace(id.Namespace).Create(context.Background(), &obj, metav1.CreateOptions{})
	switch {
	case k8sErrors.IsAlreadyExists(err), k8sErrors.IsForbidden(err):
		// keep the payload's metadata so each retry merges it into a fresh read
		incoming := runtime.DeepCopyJSONValue(obj.Object["metadata"]).(map[string]any)
		retryErr := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			// retrieve the latest version before attempting update
			// RetryOnConflict uses exponential backoff to avoid exhausting the apiserver
			result, getErr := c.dynamicClient.Resource(c.res).Namespace(id.Namespace).Get(context.Background(), obj.GetName(), metav1.GetOptions{})
			if getErr != nil {
				return getErr
			}
			// update the metadata
			mergeMetadata(result.Object["metadata"].(map[string]any), runtime.DeepCopyJSONValue(incoming).(map[string]any), backendOwnedMetadata[c.kind.String()])
			if err := unstructured.SetNestedField(obj.Object, result.Object["metadata"], "metadata"); err != nil {
				return fmt.Errorf("set nested field: %w", err)
			}
			// try to send the updated object
			_, updateErr := c.dynamicClient.Resource(c.res).Namespace(id.Namespace).Update(context.Background(), &obj, metav1.UpdateOptions{})
			return updateErr
		})
		if retryErr != nil {
			return retryErr
		}
	case err != nil:
		return fmt.Errorf("apply resource: %w", err)
	default:
		return nil
	}
	return nil
}

func mergeMetadata(existing, new map[string]any, overwrite bool) {
	// merge annotations and labels
	for _, field := range []string{"annotations", "labels"} {
		if existingValues, ok := existing[field].(map[string]any); ok {
			if newValues, ok := new[field].(map[string]any); ok {
				for k, v := range newValues {
					// keep existing values unless the sender owns them
					if _, ok := existingValues[k]; ok && !overwrite {
						continue
					}
					existingValues[k] = v
				}
			}
		} else {
			existing[field] = new[field]
		}
	}
}

func (c *Client) RegisterCallbacks(_ context.Context, callbacks domain.Callbacks) {
	c.callbacks = callbacks
}

func (c *Client) Callbacks(_ context.Context) (domain.Callbacks, error) {
	return c.callbacks, nil
}

func (c *Client) VerifyObject(ctx context.Context, id domain.KindName, newChecksum string) error {
	if c.isNoOp() {
		return nil
	}
	baseObject, err := c.verifyObject(id, newChecksum)
	if err != nil {
		logger.L().Ctx(ctx).Warning("verify object, sending get object", helpers.Error(err), helpers.String("id", id.String()))
		return c.sendGetObject(ctx, id, baseObject)
	}
	return nil
}

func (c *Client) Batch(ctx context.Context, _ domain.Kind, batchType domain.BatchType, items domain.BatchItems) error {
	if c.isNoOp() {
		return nil
	}
	if f, ok := c.batchProcessingFunc[batchType]; ok {
		logger.L().Debug("batch processing", helpers.String("batch type", string(batchType)))
		return f(ctx, c, items)
	}

	return fmt.Errorf("batch type %s not supported", batchType)
}

func (c *Client) verifyObject(id domain.KindName, newChecksum string) ([]byte, error) {
	obj, err := c.getResource(id.Namespace, id.Name)
	if err != nil {
		return nil, fmt.Errorf("get resource: %w", err)
	}
	object, err := c.filterAndMarshal(obj)
	if err != nil {
		return nil, fmt.Errorf("marshal resource: %w", err)
	}
	checksum, err := storageutils.CanonicalHash(object)
	if err != nil {
		return object, fmt.Errorf("calculate checksum: %w", err)
	}
	if checksum != newChecksum {
		return object, fmt.Errorf("checksum mismatch: %s != %s", newChecksum, checksum)
	}
	return object, nil
}

func (c *Client) getExistingStorageObjects(ctx context.Context) (string, error) {
	logger.L().Debug("getting existing objects from storage", helpers.String("resource", c.res.Resource))
	var resourceVersion string
	if err := pager.New(func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
		return c.chooseLister(opts)
	}).EachListItem(context.Background(), metav1.ListOptions{}, func(run runtime.Object) error {
		d := run.(metav1.Object)
		resourceVersion = d.GetResourceVersion()
		// Static mode preserves the historical storage bootstrap behavior.
		if c.liveNamespaceExcluded(d.GetNamespace()) {
			return nil
		}
		id := domain.KindName{
			Kind:            c.kind,
			Name:            d.GetName(),
			Namespace:       d.GetNamespace(),
			ResourceVersion: domain.ToResourceVersion(d.GetResourceVersion()),
		}
		// get checksum
		checksum, err := c.getChecksum(d)
		if err != nil {
			logger.L().Ctx(ctx).Error("cannot get checksums", helpers.Error(err), helpers.String("id", id.String()))
			return nil
		}
		err = c.sendVerifyObject(ctx, id, checksum)
		if err != nil {
			logger.L().Ctx(ctx).Error("cannot handle added resource", helpers.Error(err), helpers.String("id", id.String()))
		}
		return nil
	}); err != nil {
		return "", fmt.Errorf("list resources: %w", err)
	}
	// set resource version to watch from
	return resourceVersion, nil
}

func (c *Client) filterAndMarshal(d metav1.Object) ([]byte, error) {
	storageutils.RemoveManagedFields(d)
	fields, ok := fieldsToRemove[c.kind.String()]
	if !ok {
		fields = fieldsToRemove["default"]
	}
	if un, ok := d.(*unstructured.Unstructured); ok {
		if err := storageutils.RemoveSpecificFields(un, fields); err != nil {
			return nil, fmt.Errorf("remove specific fields: %w", err)
		}
		if err := utils.MaskEnvironmentVariables(un); err != nil {
			return nil, fmt.Errorf("mask environment variables: %w", err)
		}
		return json.Marshal(un)
	}
	// add type meta information to the object
	d.(runtime.Object).GetObjectKind().SetGroupVersionKind(schema.GroupVersionKind{
		Group:   c.kind.Group,
		Version: c.kind.Version,
		Kind:    reflect.TypeOf(d).Elem().Name(),
	})
	if len(fields) == 0 {
		return json.Marshal(d)
	}
	// typed objects from the storage client (sbomsyfts) need the same fields removed.
	// Decode with UseNumber so the numbers that stay are written back exactly as they
	// came: package metadata is raw JSON and can hold values that int64 or float64
	// would change.
	b, err := json.Marshal(d)
	if err != nil {
		return nil, err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	obj := map[string]interface{}{}
	if err := dec.Decode(&obj); err != nil {
		return nil, fmt.Errorf("decode typed object: %w", err)
	}
	un := &unstructured.Unstructured{Object: obj}
	if err := storageutils.RemoveSpecificFields(un, fields); err != nil {
		return nil, fmt.Errorf("remove specific fields: %w", err)
	}
	return json.Marshal(un.Object)
}

func (c *Client) getObjectFromMeta(d metav1.Object) ([]byte, error) {
	if c.res.Group == kubescapeCustomResourceGroup {
		obj, err := c.getResource(d.GetNamespace(), d.GetName())
		if err != nil {
			return nil, fmt.Errorf("get resource: %w", err)
		}
		return c.filterAndMarshal(obj)
	}
	return c.filterAndMarshal(d)
}

// Batch processing functions
func reconcileBatchProcessingFunc(ctx context.Context, c *Client, items domain.BatchItems) error {
	logger.L().Debug("reconciliation batch started", helpers.String("resource", c.res.Resource))
	if len(items.NewChecksum) == 0 {
		return fmt.Errorf("reconciliation batch (%s) was empty - expected at least one NewChecksum message", c.res.Resource)
	}

	// create a map of resources from the client
	clientItems := map[string]metav1.Object{}
	clientItemsSet := mapset.NewSet[string]()
	if err := pager.New(func(ctx context.Context, opts metav1.ListOptions) (runtime.Object, error) {
		return c.chooseLister(opts)
	}).EachListItem(context.Background(), metav1.ListOptions{}, func(obj runtime.Object) error {
		item := obj.(metav1.Object)
		k := fmt.Sprintf("%s/%s", item.GetNamespace(), item.GetName())
		clientItems[k] = item
		clientItemsSet.Add(k)
		return nil
	}); err != nil {
		return fmt.Errorf("reconciliation: list resources: %w", err)
	}

	// create a map of resources from the server
	serverItems := map[string]domain.NewChecksum{}
	serverItemsSet := mapset.NewSet[string]()
	for _, item := range items.NewChecksum {
		k := fmt.Sprintf("%s/%s", item.Namespace, item.Name)
		serverItems[k] = item
		serverItemsSet.Add(k)
	}

	var err error

	// resources that should not be in server, send delete
	for _, k := range serverItemsSet.Difference(clientItemsSet).ToSlice() {
		item := serverItems[k]

		id := domain.KindName{
			Kind:            c.kind,
			Name:            item.Name,
			Namespace:       item.Namespace,
			ResourceVersion: item.ResourceVersion,
		}

		logger.L().Debug("reconciliation: resource should not be in server, sending delete message",
			helpers.String("resource", c.kind.String()),
			helpers.String("name", item.Name),
			helpers.String("namespace", item.Namespace))
		err = multierr.Append(err, c.sendDeleteObject(ctx, id))
	}

	// resources in common, check resource version
	for _, k := range serverItemsSet.Intersect(clientItemsSet).ToSlice() {
		item := serverItems[k]
		resource := clientItems[k]
		if c.liveNamespaceExcluded(resource.GetNamespace()) {
			continue
		}
		currentVersion := domain.ToResourceVersion(resource.GetResourceVersion())
		if currentVersion == item.ResourceVersion {
			// resource has same version, skipping
			logger.L().Debug("reconciliation: resource has same version, skipping",
				helpers.String("resource", c.kind.String()),
				helpers.String("name", item.Name),
				helpers.String("namespace", item.Namespace),
				helpers.Int("resource version", currentVersion))
			continue
		}

		// resource has changed, sending a put message
		logger.L().Debug("reconciliation: resource has changed, sending put message",
			helpers.String("resource", c.kind.String()),
			helpers.String("name", item.Name),
			helpers.String("namespace", item.Namespace),
			helpers.Int("batch resource version", item.ResourceVersion),
			helpers.Int("current resource version", currentVersion))
		newObject, marshalErr := c.getObjectFromMeta(resource)
		if marshalErr != nil {
			err = multierr.Append(err, fmt.Errorf("marshal resource: %w", marshalErr))
			continue
		}
		id := domain.KindName{
			Kind:            c.kind,
			Name:            item.Name,
			Namespace:       item.Namespace,
			ResourceVersion: item.ResourceVersion,
		}
		checksum, errChecksum := c.getChecksum(resource)
		if errChecksum != nil {
			err = multierr.Append(err, fmt.Errorf("get checksum: %w", errChecksum))
			continue
		}
		err = multierr.Append(err, c.sendPutObject(ctx, id, checksum, newObject))
	}

	// resources missing in server, send verify checksum
	for _, k := range clientItemsSet.Difference(serverItemsSet).ToSlice() {
		item := clientItems[k]

		if c.isFiltered(item) {
			logger.L().Debug("reconciliation: resource missing in server should be filtered, skipping",
				helpers.String("resource", c.kind.String()),
				helpers.String("name", item.GetName()),
				helpers.String("namespace", item.GetNamespace()))
			continue
		}

		resourceVersion := domain.ToResourceVersion(item.GetResourceVersion())
		id := domain.KindName{
			Kind:            c.kind,
			Name:            item.GetName(),
			Namespace:       item.GetNamespace(),
			ResourceVersion: resourceVersion,
		}

		// same checksum as the watch and startup paths: storage lists metadata only,
		// so hashing the list item would not hash the object
		checksum, errChecksum := c.getChecksum(item)
		if errChecksum != nil {
			err = multierr.Append(err, fmt.Errorf("get checksum: %w", errChecksum))
			continue
		}

		logger.L().Debug("reconciliation: resource missing in server, sending verify message",
			helpers.String("resource", c.res.Resource),
			helpers.String("name", item.GetName()),
			helpers.String("namespace", item.GetNamespace()))
		// remove cached object
		c.deleteShadowObject(id.String())
		// send verify message
		err = multierr.Append(err, c.sendVerifyObject(ctx, id, checksum))
	}

	return nil
}

func defaultBatchProcessingFunc(ctx context.Context, c *Client, items domain.BatchItems) error {
	var err error
	for _, item := range items.GetObject {
		id := domain.KindName{
			Kind:            c.kind,
			Name:            item.Name,
			Namespace:       item.Namespace,
			ResourceVersion: item.ResourceVersion,
		}
		err = multierr.Append(err, c.GetObject(ctx, id, unsafe.Slice(unsafe.StringData(item.BaseObject), len(item.BaseObject))))
	}

	for _, item := range items.NewChecksum {
		id := domain.KindName{
			Kind:            c.kind,
			Name:            item.Name,
			Namespace:       item.Namespace,
			ResourceVersion: item.ResourceVersion,
		}
		err = multierr.Append(err, c.VerifyObject(ctx, id, item.Checksum))
	}

	for _, item := range items.ObjectDeleted {
		id := domain.KindName{
			Kind:            c.kind,
			Name:            item.Name,
			Namespace:       item.Namespace,
			ResourceVersion: item.ResourceVersion,
		}
		err = multierr.Append(err, c.DeleteObject(ctx, id))
	}

	for _, item := range items.PatchObject {
		id := domain.KindName{
			Kind:            c.kind,
			Name:            item.Name,
			Namespace:       item.Namespace,
			ResourceVersion: item.ResourceVersion,
		}
		err = multierr.Append(err, c.PatchObject(ctx, id, item.Checksum, unsafe.Slice(unsafe.StringData(item.Patch), len(item.Patch))))
	}

	for _, item := range items.PutObject {
		id := domain.KindName{
			Kind:            c.kind,
			Name:            item.Name,
			Namespace:       item.Namespace,
			ResourceVersion: item.ResourceVersion,
		}
		err = multierr.Append(err, c.PutObject(ctx, id, item.Checksum, unsafe.Slice(unsafe.StringData(item.Object), len(item.Object))))
	}
	return err
}

// chooseLister returns the list result for c.res using the typed storage client
// for known spdx.softwarecomposition.kubescape.io resources and falling back to
// the dynamic client for all other resources.
func (c *Client) chooseLister(opts metav1.ListOptions) (runtime.Object, error) {
	if c.storageClient != nil && c.res.Group == "spdx.softwarecomposition.kubescape.io" {
		switch c.res.Resource {
		case "containerprofiles":
			return c.storageClient.ContainerProfiles("").List(context.Background(), opts)
		case "sbomsyfts":
			return c.storageClient.SBOMSyfts("").List(context.Background(), opts)
		case "seccompprofiles":
			return c.storageClient.SeccompProfiles("").List(context.Background(), opts)
		case "vulnerabilitymanifests":
			return c.storageClient.VulnerabilityManifests("").List(context.Background(), opts)
		}
	}
	return c.dynamicClient.Resource(c.res).Namespace("").List(context.Background(), opts)
}

// chooseWatcher returns a watch.Interface for c.res using the typed storage client
// for known spdx.softwarecomposition.kubescape.io resources and falling back to
// the dynamic client for all other resources.
func (c *Client) chooseWatcher(opts metav1.ListOptions) (watch.Interface, error) {
	if c.storageClient != nil && c.res.Group == "spdx.softwarecomposition.kubescape.io" {
		switch c.res.Resource {
		case "containerprofiles":
			return c.storageClient.ContainerProfiles("").Watch(context.Background(), opts)
		case "sbomsyfts":
			return c.storageClient.SBOMSyfts("").Watch(context.Background(), opts)
		case "seccompprofiles":
			return c.storageClient.SeccompProfiles("").Watch(context.Background(), opts)
		case "vulnerabilitymanifests":
			return c.storageClient.VulnerabilityManifests("").Watch(context.Background(), opts)
		}
	}
	return c.dynamicClient.Resource(c.res).Namespace("").Watch(context.Background(), opts)
}

// getResource fetches a single resource by namespace and name using the typed
// storage client for known spdx.softwarecomposition.kubescape.io resources and
// falling back to the dynamic client for all other resources.
func (c *Client) getResource(namespace string, name string) (metav1.Object, error) {
	if c.storageClient != nil && c.res.Group == "spdx.softwarecomposition.kubescape.io" {
		switch c.res.Resource {
		case "containerprofiles":
			return c.storageClient.ContainerProfiles(namespace).Get(context.Background(), name, metav1.GetOptions{})
		case "sbomsyfts":
			return c.storageClient.SBOMSyfts(namespace).Get(context.Background(), name, metav1.GetOptions{})
		case "seccompprofiles":
			return c.storageClient.SeccompProfiles(namespace).Get(context.Background(), name, metav1.GetOptions{})
		case "vulnerabilitymanifests":
			return c.storageClient.VulnerabilityManifests(namespace).Get(context.Background(), name, metav1.GetOptions{})
		}
	}
	return c.dynamicClient.Resource(c.res).Namespace(namespace).Get(context.Background(), name, metav1.GetOptions{})
}

func (c *Client) skipNamespace(ns string) bool {
	if c.namespaceFilters != nil {
		return c.namespaceFilters.skip(ns)
	}
	if includeNamespaces := c.includeNamespaces; len(includeNamespaces) > 0 {
		if !slices.Contains(includeNamespaces, ns) {
			// skip ns not in IncludeNamespaces
			return true
		}
	} else if excludeNamespaces := c.excludeNamespaces; len(excludeNamespaces) > 0 {
		if slices.Contains(excludeNamespaces, ns) {
			// skip ns in ExcludeNamespaces
			return true
		}
	}
	return false
}

func stripSuffix(name string) string {
	lastHyphen := strings.LastIndex(name, "-")
	if lastHyphen != -1 && strings.HasPrefix(name[lastHyphen:], "-") {
		return name[:lastHyphen]
	}
	return name
}
