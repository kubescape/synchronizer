# Synchronizer Tests Module

This is a separate module which imports the event ingester and the synchronizer server in order to run integration tests.

## Running locally

Requires Docker and read access to `github.com/armosec/backend`. Set `GIT_LFS_SKIP_SMUDGE=1` so `event-ingester-service` LFS test fixtures do not exceed Go's module zip size limit:

```bash
cd tests
GIT_LFS_SKIP_SMUDGE=1 GOPRIVATE=github.com/armosec/* go test -v ./... -run TestSynchronizer_TC01_InCluster --timeout=40m --tags=integration
```
