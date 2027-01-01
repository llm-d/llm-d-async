# Upgrade or roll back a single-replica Async Processor

Use this procedure for a patch or an upgrade from the previous release (N−1 to N) of the `llm-d-async` Helm chart. This guide covers the default single-replica deployment (`ap.replicaCount: 1` on main). For multiple replicas, check the [support matrix](guides/multi-replica.md#support-matrix) for your transport. Even with `replicas: 1`, the default Kubernetes rolling update can start the new Pod while the old one is still consuming work. With the same settings in both Pods, the overlap can double total worker concurrency and the effective `local-max-concurrency` limit across both Pods. See [concurrency and gates](guides/multi-replica.md#concurrency-and-gates).

## Before changing the release

1. Record the deployed Helm revision, chart and image. Keep the release values in a protected location and check that referenced Secrets and broker storage will be available to both revisions. Read the [release notes](../RELEASE-NOTES.md) between the two versions.
2. Check the [router metrics, headers and CRD versions](upstream-versions.md). Upgrade the router first if the target processor needs a newer contract, and verify the configured gates against the live pool. Use the [supported producer and processor versions](compatibility.md#supported-skew) for your transport. Upgrade the processor before enabling a producer feature that writes a new format.
3. Choose a rolling update only when **both versions can read everything written to the shared queues, retries and result routes**. An older reader can discard a message it cannot decode ([#561](https://github.com/llm-d/llm-d-async/issues/561)). For incompatible or unknown formats, or for Redis Pub/Sub, use the drained cutover below. Keep new write formats disabled during the rollout.

Set the names to your installation. This example uses the published v1.0.0 chart as the target for v0.11.0. Prepare `target-values.yaml` for the target release, checking any explicit `ap.image.tag` against the intended image. The transport and rollback notes below also cover features introduced in v1.1.0.

```sh
release=llm-d-async
namespace=llm-d-async
deployment=llm-d-async
selector="app.kubernetes.io/name=llm-d-async,app.kubernetes.io/instance=$release"
chart=oci://ghcr.io/llm-d/charts/llm-d-async
target=v1.0.0
values=target-values.yaml

helm history "$release" -n "$namespace"
kubectl get deployment "$deployment" -n "$namespace" -o wide
helm template "$release" "$chart" -n "$namespace" --version "$target" \
  -f "$values" --is-upgrade --show-only templates/ap-deployments.yaml
```

Record the healthy `deployed` revision as `good_revision` for rollback. Compare the rendered image, flags, selector, Secret references and termination grace period with the running Deployment. Deprecated transport values are translated by the chart and reported in its NOTES.

Check the grace period on the **outgoing** Pod. On main, the chart sets `terminationGracePeriodSeconds` to `ap.drainTimeout` in whole seconds plus 10 seconds (130 seconds at the default `2m`). Charts through v1.1.0 fix the grace period at 130 seconds. With those charts, keep the drain timeout at or below `2m` or use a Deployment overlay to allow time for a longer drain and shutdown. Kubernetes can kill the process when the grace period expires, leaving Redis sorted-set claims to wait for lease expiry and reclamation.

## What happens to queued work

| Transport | During the handover |
|---|---|
| `redis-sortedset` | Keep the same queue, retry queue and Redis database. The claim's owner token fences lease renewal and terminal result publication. An unfinished claim can wait for the remaining lease and the next reclaim scan, even after graceful shutdown. Allow that time in request deadlines. A crash after a destructive pop can lose a request on v0.9.0 and earlier. [v0.9.1](https://github.com/llm-d/llm-d-async/releases/tag/v0.9.1) introduced leased dequeue. [Durable dequeue](guides/durable-dequeue.md) |
| `gcp-pubsub` | Keep the same subscription and result topic. The processor ACKs valid requests after the result is published. NACKs and expired ACK deadlines permit redelivery. Keep the result consumer running and deduplicate redeliveries. On v0.11.0 and v1.0.0, overlapping deliveries of the same message ID to one processor can stall shutdown before `ap.drainTimeout` starts. v1.1.0 includes [the fix for #576](https://github.com/llm-d/llm-d-async/pull/577), which uses a separate result signal for each delivery. |
| `sql` (experimental) | The SQL transport and result leasing first shipped in v1.1.0. A processor with SQL support applies expand-first migrations before new SQL producers start. A consumer using result leases needs migration `0002`. Allow for the result-table lock while that migration builds its indexes. A clean handover drains in-flight work on leased partitions. After a crash, work can wait for lease expiry and be delivered again. Keeping SQL on rollback requires both versions to support the transport and its migration contract. Keep the migrated schema and check the release notes for exceptions. [SQL migrations](sql-migrations.md) |
| `redis-pubsub` (deprecated) | Pause publishers and finish outstanding requests with the original processor and result subscribers connected. Two subscribed processors can both receive a publication, and publications during a subscriber gap have no replay. Resume publishers only after the replacement is subscribed. |

Redis sorted-set releases from v0.9.1 through v1.1.0 can enqueue a retry before checking claim ownership. If a lease expires and another Pod reclaims the request, the previous owner's retry can cause another dispatch. Use a drained cutover when duplicate dispatch during handover is unacceptable. [#625](https://github.com/llm-d/llm-d-async/issues/625)

**Drained cutover.** Pause submissions and let the current processor and consumers finish. Reconcile submitted IDs with terminal results. Confirm that every request queue, delayed retry queue, in-flight claim and result route has drained, including unacknowledged results. Check broker state and the [processor metrics](observability.md). An empty pending queue can still have claimed or buffered work. For polled backlog, require `llm_d_async_async_broker_backlog_source_available == 1` before using its value. On releases without that gauge, inspect the broker directly. If the target uses a different key layout, do this on the source layout before changing it.

Use a maintenance window to exclude overlapping readers. On main, `ap.strategy` defaults to `RollingUpdate` with `maxUnavailable: 0` and `maxSurge: 1`. Set `ap.strategy.type` to `Recreate` to omit `rollingUpdate` and stop the old Pod before starting its replacement. Charts through v1.1.0 expose no strategy value. For those charts, a Deployment overlay can set `spec.strategy.type: Recreate` without a `rollingUpdate` field. Alternatively, after draining, stop the old Pod before either a Helm upgrade or rollback. Verify the example selector matches the live Deployment. Pause reconcilers that could restore replicas early and wait for the old Pod to be deleted before running Helm.

```sh
kubectl scale deployment/"$deployment" -n "$namespace" --replicas=0
kubectl wait -n "$namespace" --for=delete pod -l "$selector" --timeout=5m
```

## Upgrade and verify

```sh
helm upgrade "$release" "$chart" -n "$namespace" --version "$target" \
  -f "$values" --wait --timeout 10m
```

After a manual scale-down, Helm restores the replica count from the target chart. On main, `ap.replicaCount` defaults to `1`. Charts through v1.1.0 hardcode `replicas: 1`.

On main, changing `ap.workerPools`, `ap.transformConfig` or `ap.requestMergePolicyConfig` changes the Pod template’s `checksum/config`, so even a ConfigMap-only upgrade triggers a rollout. On charts through v1.1.0, if only startup configuration changed and the old Pod is still running, restart it using the same handover policy. For a rolling update, use `kubectl rollout restart deployment/"$deployment" -n "$namespace"`.

```sh
kubectl rollout status deployment/"$deployment" -n "$namespace" --timeout=10m
kubectl get pods -n "$namespace" -l "$selector" \
  -o 'custom-columns=POD:.metadata.name,IMAGE:.spec.containers[*].image,READY:.status.containerStatuses[*].ready'
helm history "$release" -n "$namespace"
```

Check that only the intended processor image is running and ready. Submit one request with a known ID and read its terminal result from the expected route. Verify the configured gates open with capacity and that the queue drains before resuming normal submissions or enabling new formats.

## Roll back

1. Pause new writes in any format the old version cannot consume. Drain with the **new** processor and compatible consumers still running. Apply these checks to each enabled feature.

   | Feature | Handoff to the old version |
   |---|---|
   | Binary response bodies | Binary result encoding first shipped in v1.1.0. Upgrade consumers before submitting requests that return non-UTF-8 bodies. When `payload_encoding` is `base64`, decode `payload` with `ResultMessage.Body()` in Go or the equivalent in your client. Before rolling back to v1.0.0 or any build without binary support, pause those requests and drain their jobs and results with the compatible versions. [Result messages](transports.md#result-messages) |
   | Redis payload references | Disable `WithPayloadKeys` on all producers. Finish queued, delayed and claimed requests that refer to external payloads. Older dispatchers can send a null body. [Payload storage](transports.md#payload-storage) |
   | Durable Redis results | Keep a durable consumer on its route until pending results are checkpointed and all claims ACKed (or reclaimed and ACKed). Stop that consumer before switching the same route to destructive `GetResult`. When upgrading, roll out enriched result publishers before durable consumers. [Result delivery](guides/durable-result-delivery.md#rollout) |
   | SQL transport and result leases | To roll back to v1.0.0 or another build without SQL, drain SQL requests and results with the current processor and consumers. Move producers and consumers to a transport supported by the saved revision and verify that revision is configured for it before rolling back. For a rollback that keeps SQL, checkpoint results and finish `AckResult` calls before switching back to destructive `GetResult`/`GetResults` reads. Keep the migrated schema. On schema `0002`, destructive reads skip live result leases and can consume those rows after the lease expires. [SQL result delivery](guides/durable-result-delivery.md#sql-transport) |
   | Redis Cluster key layout | Drain requests, retries, claims and outstanding results on the active backend before switching clients or key mode. Cluster and standalone/Sentinel use different private claim keys. Move producers, processor and consumers together. [Cluster cutover](transports.md#redis-cluster-and-sentinel) |

   On main, a `redis-sortedset` processor holds requests of a `request_kind` it does not know instead of deleting them. If `llm_d_async_async_unrecognized_requests` is above 0 after the rollback, these requests wait for the newer version. [Durable dequeue](guides/durable-dequeue.md#requests-of-a-newer-version)

2. If mixed-version reads are unsafe, use the scale-to-zero steps above before restoring the old revision. This also covers a saved revision that used the default rolling strategy. Verify the saved revision's image, Secrets and broker settings. Roll back to the recorded revision (set `good_revision` to its numeric value from `helm history`).

   ```sh
   helm rollback "$release" "$good_revision" -n "$namespace" --wait --timeout 10m
   ```

3. Helm restores the replica count from the saved chart manifest. Repeat the rollout, image, gate and end-to-end request checks before resuming submissions. Roll back the router only after verifying that the restored processor can use its metrics and headers.

For installations still using the old `async-processor` chart, the [chart rename](https://github.com/llm-d/llm-d-async/pull/340) changed the immutable Deployment selector. Plan a drained uninstall and reinstall, retain broker data and external Secrets, and keep the old chart and values for recovery. Helm revision rollback applies within a release that still has its history.

Cross-component rollout work is tracked in [llm-d#3073](https://github.com/llm-d/llm-d/issues/3073).
