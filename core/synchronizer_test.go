package core

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSynchronizer_ObjectAdded(t *testing.T) {
	ctx, clientAdapter, serverAdapter := initTest(t)
	// add object
	err := clientAdapter.TestCallVerifyObject(ctx, kindDeployment, object)
	assert.NoError(t, err)
	// check object added
	assertResourceEventually(t, serverAdapter, kindDeployment.String(), object)
}

func TestSynchronizer_ObjectDeleted(t *testing.T) {
	ctx, clientAdapter, serverAdapter := initTest(t)
	// pre: add object
	clientAdapter.StoreResource(kindDeployment.String(), object)
	serverAdapter.StoreResource(kindDeployment.String(), object)
	// delete object
	err := clientAdapter.TestCallDeleteObject(ctx, kindDeployment)
	assert.NoError(t, err)
	// check object deleted
	assert.Eventually(t, func() bool {
		_, ok := serverAdapter.LoadResource(kindDeployment.String())
		return !ok
	}, 5*time.Second, 10*time.Millisecond)
}

func TestSynchronizer_ObjectModified(t *testing.T) {
	ctx, clientAdapter, serverAdapter := initTest(t)
	// pre: add object
	clientAdapter.StoreResource(kindDeployment.String(), object)
	serverAdapter.StoreResource(kindDeployment.String(), object)
	// modify object
	err := clientAdapter.TestCallPutOrPatch(ctx, kindDeployment, object, objectClientV2)
	assert.NoError(t, err)
	// check object modified
	assertResourceEventually(t, serverAdapter, kindDeployment.String(), objectClientV2)
}

// TestMessageErrorLogsHaveOneCopy checks that all message types log their errors
// through the same code in listenForSyncEvents. Each case used to have its own copy.
func TestMessageErrorLogsHaveOneCopy(t *testing.T) {
	src, err := os.ReadFile("synchronizer.go")
	require.NoError(t, err)
	// one is for the generic message, before its type is known, the other is in decode
	assert.Equal(t, 2, strings.Count(string(src), `"cannot unmarshal message"`), "use decode")
	assert.Equal(t, 1, strings.Count(string(src), `"error handling message"`), "use logHandlingError")
}
