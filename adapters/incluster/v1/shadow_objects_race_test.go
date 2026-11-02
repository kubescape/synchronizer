package incluster

import (
	"context"
	"sync"
	"testing"

	"github.com/kubescape/synchronizer/domain"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic/fake"
)

// The watch goroutine updates the shadow objects through callPutOrPatch while the message
// worker deletes and rewrites them through DeleteObject and patchObject; the two must not
// touch the map at the same time. Run with -race.
func TestShadowObjectsAreSafeForConcurrentUse(t *testing.T) {
	c := &Client{
		dynamicClient: fake.NewSimpleDynamicClient(runtime.NewScheme()),
		res:           schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"},
		kind:          &domain.Kind{Group: "apps", Version: "v1", Resource: "deployments"},
		Strategy:      domain.PatchStrategy,
		ShadowObjects: map[string][]byte{},
		callbacks: domain.Callbacks{
			PutObject:   func(context.Context, domain.KindName, string, []byte) error { return nil },
			PatchObject: func(context.Context, domain.KindName, string, []byte) error { return nil },
		},
	}
	id := domain.KindName{Kind: c.kind, Namespace: "default", Name: "app"}
	objects := [][]byte{[]byte(`{"a":1}`), []byte(`{"a":2}`)}
	ctx := context.Background()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			require.NoError(t, c.callPutOrPatch(ctx, id, "", nil, objects[i%2]))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			_ = c.DeleteObject(ctx, id) // the fake client answers not found, the shadow entry goes either way
		}
	}()
	wg.Wait()
}
