package core

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gobwas/ws/wsutil"
	"github.com/kubescape/go-logger"
	"github.com/kubescape/synchronizer/adapters"
	"github.com/kubescape/synchronizer/domain"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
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

type errorBehaviorAdapter struct {
	*adapters.MockAdapter
	fail    bool
	barrier chan struct{}
	mu      sync.Mutex
	calls   []string
}

func (a *errorBehaviorAdapter) record(op string) error {
	a.mu.Lock()
	a.calls = append(a.calls, op)
	a.mu.Unlock()
	if a.fail {
		return errors.New(op + " failed")
	}
	return nil
}

func (a *errorBehaviorAdapter) calledOps() []string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]string(nil), a.calls...)
}

func (a *errorBehaviorAdapter) DeleteObject(_ context.Context, id domain.KindName) error {
	if id.Name == "barrier" {
		a.barrier <- struct{}{}
		return nil
	}
	return a.record("delete")
}

func (a *errorBehaviorAdapter) GetObject(_ context.Context, _ domain.KindName, _ []byte) error {
	return a.record("get")
}

func (a *errorBehaviorAdapter) PatchObject(_ context.Context, _ domain.KindName, _ string, _ []byte) error {
	return a.record("patch")
}

func (a *errorBehaviorAdapter) PutObject(_ context.Context, _ domain.KindName, _ string, _ []byte) error {
	return a.record("put")
}

func (a *errorBehaviorAdapter) VerifyObject(_ context.Context, _ domain.KindName, _ string) error {
	return a.record("verify")
}

func (a *errorBehaviorAdapter) Batch(_ context.Context, _ domain.Kind, _ domain.BatchType, _ domain.BatchItems) error {
	return a.record("batch")
}

func invalidMessageDrops(t *testing.T, reader *metric.ManualReader) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))
	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "synchronizer.drops" {
				continue
			}
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				if v, ok := dp.Attributes.Value(attribute.Key("reason")); ok && v.AsString() == "invalid_message" {
					total += dp.Value
				}
			}
		}
	}
	return total
}

func TestListenForSyncEvents_MessageErrorBehavior(t *testing.T) {
	reader := metric.NewManualReader()
	mp := metric.NewMeterProvider(metric.WithReader(reader))
	oldMP := otel.GetMeterProvider()
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		otel.SetMeterProvider(oldMP)
		_ = mp.Shutdown(context.Background())
		logger.L().SetWriter(os.Stderr)
	})

	kind := map[string]any{"group": "apps", "version": "v1", "resource": "deployments"}
	barrier, err := json.Marshal(map[string]any{
		"event": domain.EventObjectDeleted,
		"kind":  kind,
		"name":  "barrier",
		"msgId": "barrier-id",
	})
	require.NoError(t, err)

	sendAndWait := func(t *testing.T, payload []byte, fail bool) (logOutput string, ops []string, dropsDelta int64) {
		t.Helper()
		logPath := filepath.Join(t.TempDir(), "log")
		f, err := os.Create(logPath)
		require.NoError(t, err)
		logger.InitLogger("pretty")
		logger.L().SetWriter(f)

		beforeDrops := invalidMessageDrops(t, reader)
		ctx := context.WithValue(context.Background(), domain.ContextKeyClientIdentifier, domain.ClientIdentifier{
			Account: "acc",
			Cluster: "clu",
		})
		adapter := &errorBehaviorAdapter{
			MockAdapter: adapters.NewMockAdapter(true),
			fail:        fail,
			barrier:     make(chan struct{}, 1),
		}
		local, remote := net.Pipe()
		defer remote.Close()

		client, err := NewSynchronizerClient(ctx, []adapters.Adapter{adapter}, local, nil)
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() { done <- client.listenForSyncEvents(ctx) }()

		for _, frame := range [][]byte{payload, barrier} {
			require.NoError(t, remote.SetWriteDeadline(time.Now().Add(5*time.Second)))
			require.NoError(t, wsutil.WriteServerBinary(remote, frame))
		}
		select {
		case <-adapter.barrier:
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for barrier message")
		}
		require.NoError(t, client.Stop(ctx))
		<-done
		require.NoError(t, f.Close())
		out, err := os.ReadFile(logPath)
		require.NoError(t, err)

		afterDrops := invalidMessageDrops(t, reader)
		return string(out), adapter.calledOps(), afterDrops - beforeDrops
	}

	t.Run("malformed generic message logs error, drops invalid_message, and keeps running", func(t *testing.T) {
		logOut, ops, drops := sendAndWait(t, []byte("{not-json"), false)
		assert.Empty(t, ops)
		assert.Equal(t, int64(1), drops)
		assert.Contains(t, logOut, "[error] cannot unmarshal message.")
		assert.Contains(t, logOut, "error: ")
		assert.Contains(t, logOut, "target: domain.Generic")
	})

	events := []struct {
		event    string
		op       string
		errWrap  string
		badField string
		hasID    bool
	}{
		{event: "batch", op: "batch", errWrap: "batch: batch failed", badField: "batchType", hasID: false},
		{event: "getObject", op: "get", errWrap: "get object: get failed", badField: "name", hasID: true},
		{event: "newChecksum", op: "verify", errWrap: "verify object: verify failed", badField: "name", hasID: true},
		{event: "objectDeleted", op: "delete", errWrap: "delete object: delete failed", badField: "name", hasID: true},
		{event: "patchObject", op: "patch", errWrap: "patch object: patch failed", badField: "name", hasID: true},
		{event: "putObject", op: "put", errWrap: "put object: put failed", badField: "name", hasID: true},
	}

	buildMsg := func(t *testing.T, event string, bad bool) []byte {
		t.Helper()
		msg := map[string]any{
			"event":           domain.ValuesToEvent[event],
			"kind":            kind,
			"msgId":           "m-1",
			"name":            "app",
			"namespace":       "ns",
			"resourceVersion": 7,
			"checksum":        "sum",
			"patch":           "{p}",
			"object":          "{o}",
			"baseObject":      "{b}",
			"batchType":       "default",
			"items":           map[string]any{},
		}
		if bad {
			msg["name"], msg["batchType"] = 5, 5
		}
		data, err := json.Marshal(msg)
		require.NoError(t, err)
		return data
	}

	for _, tc := range events {
		t.Run(tc.event+"/malformed", func(t *testing.T) {
			logOut, ops, drops := sendAndWait(t, buildMsg(t, tc.event, true), false)
			assert.Empty(t, ops)
			assert.Equal(t, int64(1), drops)
			assert.Contains(t, logOut, "[error] cannot unmarshal message.")
			assert.Contains(t, logOut, "; account: acc; cluster: clu; event: "+tc.event+"; kind: apps/v1/deployments; msgid: m-1")
			assert.Contains(t, logOut, tc.badField)
		})

		t.Run(tc.event+"/handler_error", func(t *testing.T) {
			logOut, ops, drops := sendAndWait(t, buildMsg(t, tc.event, false), true)
			assert.Equal(t, []string{tc.op}, ops)
			assert.Zero(t, drops)
			wantFields := "error: " + tc.errWrap + "; account: acc; cluster: clu; event: " + tc.event
			if tc.hasID {
				wantFields += "; id: apps/v1/deployments/ns/app"
			}
			wantFields += "; msgid: m-1"
			assert.Contains(t, logOut, "[error] error handling message. "+wantFields)
		})

		t.Run(tc.event+"/success", func(t *testing.T) {
			logOut, ops, drops := sendAndWait(t, buildMsg(t, tc.event, false), false)
			assert.Equal(t, []string{tc.op}, ops)
			assert.Zero(t, drops)
			assert.NotContains(t, logOut, "[error]")
		})
	}
}
