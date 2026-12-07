package utils

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/pprof"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"time"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/cenkalti/backoff/v4"
	"github.com/davecgh/go-spew/spew"
	"github.com/google/uuid"
	"github.com/kubescape/go-logger"
	"github.com/kubescape/go-logger/helpers"
	"github.com/kubescape/k8s-interface/workloadinterface"
	spdxv1beta1 "github.com/kubescape/storage/pkg/generated/clientset/versioned/typed/softwarecomposition/v1beta1"
	"github.com/kubescape/synchronizer/domain"

	"github.com/pmezard/go-difflib/difflib"
	"github.com/stretchr/testify/assert"
	"golang.org/x/mod/semver"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/util/homedir"
)

const maskedValue = "XXXXXX"

// unmaskedEnvNames lists the exact names of environment variables whose literal value is kept
// when masking. ACTIONS_RUNNER_REQUIRE_JOB_CONTAINER is a non-secret ARC (Actions Runner Controller)
// setting that the backend needs to tell whether workflow code can run in the runner pod.
// The list is hard-coded on purpose: do not add names that can carry secrets.
var unmaskedEnvNames = map[string]struct{}{
	"ACTIONS_RUNNER_REQUIRE_JOB_CONTAINER": {},
}

func NewMsgId() string {
	return uuid.NewString()
}

func ContextFromGeneric(parent context.Context, generic domain.Generic) context.Context {
	ctx := context.WithValue(parent, domain.ContextKeyDepth, generic.Depth)
	ctx = context.WithValue(ctx, domain.ContextKeyMsgId, generic.MsgId)
	return ctx
}

func ContextFromIdentifiers(parent context.Context, id domain.ClientIdentifier) context.Context {
	return context.WithValue(parent, domain.ContextKeyClientIdentifier, domain.ClientIdentifier{
		Account: id.Account,
		Cluster: id.Cluster,
	})
}

func ClientIdentifierFromContext(ctx context.Context) domain.ClientIdentifier {
	return ctx.Value(domain.ContextKeyClientIdentifier).(domain.ClientIdentifier)
}

// ContextWithConnectionCloser attaches the function that ends the connection a context
// serves, for the backend adapter to close a connection a newer one supersedes.
func ContextWithConnectionCloser(ctx context.Context, closer func()) context.Context {
	return context.WithValue(ctx, domain.ContextKeyConnectionCloser, closer)
}

func ConnectionCloserFromContext(ctx context.Context) func() {
	closer, _ := ctx.Value(domain.ContextKeyConnectionCloser).(func())
	return closer
}

func AccessKeyFromContext(ctx context.Context) string {
	v, _ := ctx.Value(domain.ContextKeyAccessKey).(string)
	return v
}

func DeptMsgIdFromContext(ctx context.Context) (int, string) {
	depth := ctx.Value(domain.ContextKeyDepth)
	if depth == nil {
		depth = 0
	}
	msgId := ctx.Value(domain.ContextKeyMsgId)
	if msgId == nil {
		msgId = NewMsgId()
	}
	return depth.(int), msgId.(string)
}

//goland:noinspection GoUnusedExportedFunction
func CompareJson(a, b []byte) bool {
	var aData any
	var bData any
	err := json.Unmarshal(a, &aData)
	if err != nil {
		logger.L().Error("cannot unmarshal a", helpers.Error(err))
		return false
	}
	err = json.Unmarshal(b, &bData)
	if err != nil {
		logger.L().Error("cannot unmarshal b", helpers.Error(err))
		return false
	}
	equal := assert.ObjectsAreEqual(aData, bData)
	if !equal {
		fmt.Println(diff(aData, bData))
	}
	return equal
}

func diff(expected any, actual any) string {
	if expected == nil || actual == nil {
		return ""
	}

	et, ek := typeAndKind(expected)
	at, _ := typeAndKind(actual)

	if et != at {
		return ""
	}

	if ek != reflect.Struct && ek != reflect.Map && ek != reflect.Slice && ek != reflect.Array && ek != reflect.String {
		return ""
	}

	var e, a string

	switch et {
	case reflect.TypeFor[string]():
		e = reflect.ValueOf(expected).String()
		a = reflect.ValueOf(actual).String()
	case reflect.TypeFor[time.Time]():
		e = spewConfigStringerEnabled.Sdump(expected)
		a = spewConfigStringerEnabled.Sdump(actual)
	default:
		e = spewConfig.Sdump(expected)
		a = spewConfig.Sdump(actual)
	}

	diff, _ := difflib.GetUnifiedDiffString(difflib.UnifiedDiff{
		A:        difflib.SplitLines(e),
		B:        difflib.SplitLines(a),
		FromFile: "Expected",
		FromDate: "",
		ToFile:   "Actual",
		ToDate:   "",
		Context:  1,
	})

	return "\n\nDiff:\n" + diff
}

var spewConfig = spew.ConfigState{
	Indent:                  " ",
	DisablePointerAddresses: true,
	DisableCapacities:       true,
	SortKeys:                true,
	DisableMethods:          true,
	MaxDepth:                10,
}

var spewConfigStringerEnabled = spew.ConfigState{
	Indent:                  " ",
	DisablePointerAddresses: true,
	DisableCapacities:       true,
	SortKeys:                true,
	MaxDepth:                10,
}

func typeAndKind(v any) (reflect.Type, reflect.Kind) {
	t := reflect.TypeOf(v)
	k := t.Kind()

	if k == reflect.Pointer {
		t = t.Elem()
		k = t.Kind()
	}
	return t, k
}

func NewClient() (dynamic.Interface, spdxv1beta1.SpdxV1beta1Interface, error) {
	clusterConfig, err := getConfig()
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get cluster config: %w", err)
	}
	dynamicClient, err := dynamic.NewForConfig(clusterConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create dynamic client: %w", err)
	}
	storageClient, err := spdxv1beta1.NewForConfig(clusterConfig)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create storage client: %w", err)
	}
	return dynamicClient, storageClient, nil
}

func getConfig() (*rest.Config, error) {
	// try in-cluster config first
	clusterConfig, err := rest.InClusterConfig()
	if err == nil {
		return clusterConfig, nil
	}
	// fallback to local kubeconfig
	if home := homedir.HomeDir(); home != "" {
		clusterConfig, err = clientcmd.BuildConfigFromFlags("", filepath.Join(home, ".kube", "config"))
		if err == nil {
			return clusterConfig, nil
		}
	}
	// nothing works
	return nil, errors.New("unable to find config")
}

// PulsarMessageIDtoString is taken from github.com/kubescape/event-ingester-service/utils/common.go:func PulsarMessageIDtoString
func PulsarMessageIDtoString(msgID pulsar.MessageID) string {
	batchStr := strconv.Itoa(int(msgID.BatchIdx()))
	msgIDstr := msgID.String() + ":" + batchStr
	return msgIDstr
}

func ServePprof() {
	if _, present := os.LookupEnv("ENABLE_PROFILER"); present || logger.L().GetLevel() == helpers.DebugLevel.String() {
		logger.L().Info("starting pprof server", helpers.String("port", "6060"))
		pprofMux := http.NewServeMux()
		pprofMux.HandleFunc("/debug/pprof/", pprof.Index)
		pprofMux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
		pprofMux.HandleFunc("/debug/pprof/profile", pprof.Profile)
		pprofMux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
		pprofMux.Handle("/debug/pprof/goroutine", pprof.Handler("goroutine"))
		pprofMux.Handle("/debug/pprof/heap", pprof.Handler("heap"))
		pprofMux.Handle("/debug/pprof/allocs", pprof.Handler("allocs"))
		pprofMux.Handle("/debug/pprof/threadcreate", pprof.Handler("threadcreate"))
		pprofMux.Handle("/debug/pprof/block", pprof.Handler("block"))
		pprofMux.Handle("/debug/pprof/mutex", pprof.Handler("mutex"))
		go func() {
			if err := http.ListenAndServe(":6060", pprofMux); err != nil {
				logger.L().Error("failed to start pprof server", helpers.Error(err))
			}
		}()
	}
}

// livenessMux serves only /healthz. It does not use http.DefaultServeMux,
// because importing net/http/pprof registers the pprof handlers there.
func livenessMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

func StartLivenessProbe() {
	mux := livenessMux()
	go func() {
		if err := http.ListenAndServe(":7888", mux); err != nil {
			logger.L().Error("failed to start liveness probe", helpers.Error(err))
		}
	}()
}

func StringValueBigger(s1, s2 string) bool {
	i1, err := strconv.Atoi(s1)
	if err != nil {
		return false
	}
	i2, err := strconv.Atoi(s2)
	if err != nil {
		return false
	}
	return i1 > i2
}

func NewBackOff(neverStop bool) backoff.BackOff {
	b := backoff.NewExponentialBackOff()
	// never stop retrying (unless PermanentError is returned)
	if neverStop {
		b.MaxElapsedTime = 0
	}
	return b
}

// GreaterOrEqualVersion returns true if a version is greater or equal to b
func GreaterOrEqualVersion(a string, b string) bool {
	return semver.Compare(a, b) >= 0
}

func IsBatchMessageSupported(version string) bool {
	const minimumSupportedVersion = "v0.0.57"

	if version == "" {
		return false
	}

	return GreaterOrEqualVersion(version, minimumSupportedVersion)
}

func FileToUnstructured(path string) *unstructured.Unstructured {
	b, _ := os.ReadFile(path)
	u := &unstructured.Unstructured{}
	_ = u.UnmarshalJSON(b)
	return u
}

func FileContent(path string) []byte {
	b, _ := os.ReadFile(path)
	return b
}

func isUnmaskedEnvName(name string) bool {
	_, ok := unmaskedEnvNames[name]
	return ok
}

// MaskEnvironmentVariables finds and masks the `value` of all environment variables
// in a workload's containers (main, init, and ephemeral), except for the names in unmaskedEnvNames.
// It modifies the input object in place.
func MaskEnvironmentVariables(un *unstructured.Unstructured) error {
	if un == nil {
		return nil
	}

	// maskContainers is a helper to iterate over a list of containers and mask their env vars
	maskContainers := func(containers []any) error {
		for i := range containers {
			container, ok := containers[i].(map[string]any)
			if !ok {
				continue
			}

			env, found, _ := unstructured.NestedSlice(container, "env")
			if !found {
				continue
			}

			for j := range env {
				envVar, ok := env[j].(map[string]any)
				if !ok {
					continue
				}
				// Only mask if 'value' field exists, except for allowlisted names. 'valueFrom' is left untouched.
				if name, _ := envVar["name"].(string); isUnmaskedEnvName(name) {
					continue
				}
				if _, ok := envVar["value"]; ok {
					err := unstructured.SetNestedField(envVar, maskedValue, "value")
					if err != nil {
						return fmt.Errorf("error setting nested field: %w", err)
					}
				}
			}
			// Update the env slice in the container
			err := unstructured.SetNestedSlice(container, env, "env")
			if err != nil {
				return fmt.Errorf("error setting nested slice: %w", err)
			}
		}
		return nil
	}

	// Get pod spec path based on workload kind (e.g., "spec.template.spec" for Deployment)
	podSpecPath := workloadinterface.PodSpec(un.GetKind())

	for _, containerType := range []string{"containers", "initContainers", "ephemeralContainers"} {
		// Mask containerType containers
		if containers, found, _ := unstructured.NestedSlice(un.Object, append(podSpecPath, containerType)...); found {
			err := maskContainers(containers)
			if err != nil {
				return fmt.Errorf("error masking containers: %w", err)
			}
			err = unstructured.SetNestedSlice(un.Object, containers, append(podSpecPath, containerType)...)
			if err != nil {
				return fmt.Errorf("error setting nested slice: %w", err)
			}
		}
	}

	return nil
}
