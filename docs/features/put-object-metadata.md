# Annotations and labels when PutObject updates an object

The in-cluster client's `PutObject` (`adapters/incluster/v1/client.go`) creates the object it
receives. When the object already exists it updates it instead: it takes the metadata of the
cluster's object, merges the payload's annotations and labels into it with `mergeMetadata`, and
writes the payload's content with that metadata.

How a key is merged depends on the resource's strategy:

| Key is on | Copy strategy | Patch strategy |
|---|---|---|
| the payload only | added | added |
| the cluster's object only | kept | kept |
| both | the payload's value | the cluster's value |

- **Copy strategy.** The sender owns the whole object, so an annotation or label it changes
  replaces the cluster's value. An annotation that describes the content, such as a hash of the
  spec, therefore follows the content on every update.
- **Patch strategy.** The payload is built from the sender's copy of the object, which can be
  older than the cluster's. The cluster's value wins, so a stale copy cannot move back a value
  the cluster maintains, such as `deployment.kubernetes.io/revision`.

A key the sender stops sending is not removed, in either strategy: the client cannot tell it from
a key something in the cluster added.

When the update conflicts, the client reads the object again and merges the payload's own metadata
into it, so a key only the cluster has keeps the value it has at the retry.

Tests: `Test_mergeMetadata`, `TestClient_PutObject_MetadataOnUpdate` and
`TestClient_PutObject_MetadataOnConflictRetry` in `adapters/incluster/v1/client_test.go`.
