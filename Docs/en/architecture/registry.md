# Registry and Discovery: Where Provider Addresses Come From

[Call-path overview](index.md) · [中文](../../zh/architecture/registry.md)

## Responsibility

Registry discovery looks up Provider addresses for a Java interface. It reads interface-level ZooKeeper `providers` nodes or Nacos Naming instances, converts them into endpoints for its caller, and receives address-change notifications. It **discovers addresses** rather than storing the candidates for business calls. The [service driver](selection.md) maintains and selects those candidates; [metadata](metadata.md) handles Java method definitions, and [transport](transport.md) sends requests.

## Lookup and handoff

When a business call has no service driver, `DubboClient.QueryInternalAsync` looks up Providers through `DubboClient.DiscoverProvidersAsync` → `ProviderDiscovery.GetProviderEndPointsAsync`. Discovery returns a backend-neutral `ProviderRegistrySnapshot`: available endpoints, a confirmed empty snapshot, or a status such as temporary unavailability or invalid request. Only an `Available` snapshot is handed to a new driver. Before selecting from newly discovered endpoints, the client rechecks metadata-based protocol restrictions, including the HTTP/JSON overload restriction, even when a newer concurrent discovery has superseded its own snapshot. Without endpoints, no request is sent. A call with an existing driver but no endpoints also actively looks up Providers. Having candidates but no available actuator is a selection problem, not a reason to rediscover addresses.

Before reading Java method definitions, metadata may also find Providers through `GetProviderEndPointsForMetadataAsync`. This reuses discovery without creating a business-call driver. `ProviderDiscovery` uses a lazy task to share one in-flight lookup per service and removes it on completion; it does not maintain a second callable-candidate list. Temporary failures preserve existing driver candidates; only a confirmed empty snapshot clears them.

| Source | How addresses are found | How changes are reported |
| --- | --- | --- |
| ZooKeeper | `ZooKeeperProviderRegistry` reads `dubbo://` and `tri://` children under the interface's `providers` path and normalizes endpoints. It accepts hosts that parse as IP addresses and does not perform DNS resolution. | A shared adapter watcher converts one-shot children watches into service-level snapshot invalidations. Empty provider directories are watched too; an existence watch on the `providers` path observes its creation even when the directory is missing, without listing the parent interface node. |
| Nacos Naming | `NacosProviderRegistry` queries instances by interface and group, using only healthy, enabled instances. | `MyNacos` Naming subscriptions emit the same service-level invalidation notification. |

An empty snapshot, temporary unavailability, invalid requests, and authorization failures have distinct states. ZooKeeper children filtered out as unusable produce an empty endpoint snapshot; URLs with missing or zero ports are ignored individually so malformed registrations cannot invalidate healthy siblings; SDK/connection failures are not represented as empty results. ZooKeeper path validation and SDK `ArgumentException`/`BadArguments`, and Nacos invalid-parameter responses map to invalid request; invalid composed ZooKeeper paths are rejected before registering routes or making reads; ZooKeeper `NoAuth`/`AuthFailed` and Nacos `NO_RIGHT` responses map to permission denied.

## Changes and state updates

ZooKeeper and Nacos events are converted to service-level snapshot invalidations. Discovery rereads a complete snapshot after an event. If an event races the initial read, refresh is queued after the in-flight read finishes, including a failed read, so synchronous subscription callbacks cannot reenter the lookup and coalescing cannot swallow the invalidation. If a driver exists or its initial snapshot is still being applied, discovery updates the candidates and sequence watermark. This prevents an older first snapshot from being installed after the notification. If only cached metadata exists, the cache is refreshed. With no driver, pending application, or cached metadata, the notification does not create a new driver. Notifications do not replay business requests.

An `Available` snapshot updates the driver. Registry refreshes also refresh cached metadata when the driver is unchanged or a newer discovery has superseded the notification snapshot: a business call may already have installed a replacement provider while the cached signature still describes its predecessor. Independent metadata-center subscriptions also refresh metadata-only changes; a confirmed `Empty` snapshot clears existing candidates and refreshes cached metadata; `Unavailable` and other failures are logged without clearing candidates. ZooKeeper connection loss and session expiration remain handled by the existing connection watcher; after recovery, services are reread and watches reinstalled.

Discovery assigns a local sequence to each completed snapshot, independently of backend revisions. The client serializes comparison and driver updates per service, keeping driver creation/disposal outside the global application-state map lock. Only usable (`Available` or `Empty`) snapshots advance the application watermark, so a failed refresh cannot suppress an overlapping usable result. A delayed caller cannot overwrite newer authoritative endpoints. The shared watermark exists only while discovery/application operations overlap and is removed after the last caller finishes, including cancellation and failure. A business query makes at most three discovery attempts before reporting unstable discovery; it never applies an older snapshot to satisfy that budget. The recovery reload admits one task at a time and releases that guard even if a refresh throws, allowing the next recovery signal to retry. One service refresh throwing is logged without stopping refreshes for the remaining services.

For compatibility, `Empty` business-call results retain the existing error text (`GetSeviceProviderEndPoints fail` / `no provider`), even though discovery itself succeeded with zero providers.

Metadata resolution requires a nonempty `Available` snapshot. An `Empty` result is a recoverable discovery failure, so a temporary absence of providers does not write a permanent negative Telnet cache entry or produce a misleading provider-version error.

## Discovery retry configuration

`DubboClientConf` exposes the snapshot retry policy for both registries:

| Setting | Default | Meaning |
| --- | --- | --- |
| `ProviderDiscoveryMaxAttempts` | `3` | Complete snapshot attempts, including the initial read; set to `1` to disable retries. |
| `ProviderDiscoveryBaseDelay` | `100 ms` | First retry's exponential delay. |
| `ProviderDiscoveryMaxDelay` | `2 s` | Exponential delay cap **before** jitter. |
| `ProviderDiscoveryJitterRatio` | `0.2` | Symmetric jitter; `0` disables it, valid range is `0..1`. |

Only `Unavailable` snapshots retry. Unexpected adapter exceptions are converted to `Unavailable` and consume the same attempt budget; disposal still propagates as `ObjectDisposedException`. With defaults, the two retry delays are 80–120 ms and 160–240 ms. The capped delay can reach 2.4 s after jitter. Zero delays are allowed; negative delays, nonpositive attempts, and nonfinite or out-of-range jitter are rejected before acquiring registry connections. Delays including maximum positive jitter must stay below `Int32.MaxValue` milliseconds for runtime portability. Disposing discovery cancels its retry backoff; cancelling an individual caller does not cancel a shared lookup.

A query can perform up to three complete discoveries when newer snapshots keep winning application races. Each discovery has the configured attempt budget, so the default upper bound is nine snapshot attempts in that situation. These are separate from the SDK timeout of each operation; one snapshot can contain several SDK reads. Increasing the attempt count can multiply first-call latency. Binary Triple's existing whole-call deadline bounds the caller's wait, including discovery. Other calls remain subject to SDK timeouts. No service request is replayed by discovery retries.

ZooKeeper reads use `retryTime: 0` so there is no second layer of `MyZookeeper` retries. Watch repair is a separate best-effort subscription operation: after an unavailable snapshot it tries one watched existence/children sequence, with no internal retries, publishing the repair snapshot when that read succeeds, including a confirmed empty result, rather than discarding it. If disconnected or repair also fails, the adapter retains the service mapping and retries invalidation on `SyncConnected`. Permission failures during either the original refresh or repair stop immediate retries but retain pending watch recovery until an `Available` or `Empty` read succeeds. The adapter subscribes to the shared client's default session events as well as node watcher events. Disconnection, authentication failure, and session expiration mark all active services for watch recovery; `SyncConnected` triggers a fresh snapshot for pending services. A read that spans a session change cannot clear the new recovery marker. Registry recovery callbacks are queued outside the shared lookup factory to avoid synchronous reentry. Both the connection observer and SDK node watcher hold the adapter weakly so the shared connection does not prevent client finalization; disposal removes only its own listener. It cannot guarantee installing a watch while ZooKeeper remains unreachable; the next discovery also reinstalls it.

`ProviderRegistrySnapshot.Revision` is optional backend metadata, independent of the local sequence used for application ordering. Current ZooKeeper/Nacos adapters leave it unset: the narrow ZooKeeper children reader does not return an atomic children-list revision, and Naming supplies no equivalent revision here. Backends with a reliable revision can supply it without changing ordering semantics.

## Subscription and connection lifetime

ZooKeeper routing and pending watch-recovery records are released when a service has no in-flight lookup/application, cached driver, or cached metadata. Cleanup runs after discovery/application completes and when a driver is evicted. Cancelling one caller does not remove a subscription still needed by another caller or its unfinished shared read. Metadata lookup startup records each active acquisition under the cleanup guard, so a cleanup based on an earlier interest check cannot delete newly acquired metadata subscriptions; the shared lookup is both started and awaited outside that guard. SDK one-shot watches may still deliver a later event; released routes ignore it, and a subsequent lookup registers the service again.

`NacosProviderRegistry` owns its Naming subscriptions and removes only those subscriptions when disposed. An in-flight read may finish after discovery disposal, but its endpoints are rejected rather than published. The metadata manager independently owns its Nacos Config subscriptions. The shared ZooKeeper adapter routes provider-directory events and stops dispatch after disposal; connection state events are forwarded to the existing connection watcher.

`MultiMyZookeeperStorage` and `MultiMyNacosStorage` reuse underlying connections by address and count references; a metadata center at the same address can also reuse the registry connection. Disposing a client releases its own connection references rather than closing a shared connection still used by other clients.

## Source entry points

| File | Responsibility |
| --- | --- |
| [`DubboClient.cs`](../../../Clients/DubboClient.cs) | Coordinates discovery for calls and metadata, result handoff, driver/metadata refresh and lifecycle. |
| [`ProviderDiscovery.cs`](../../../Registry/ProviderDiscovery.cs) | Backend-neutral snapshot coordination, in-flight coalescing and handoff after changes. |
| [`ProviderRegistryAdapter.cs`](../../../Registry/ProviderRegistryAdapter.cs) | ZooKeeper/Nacos lookup, snapshot normalization, invalidation notifications and subscription lifetime. |
| [`DubboClientZookeeperWatcher.cs`](../../../Clients/DubboClientZookeeperWatcher.cs) | ZooKeeper disconnect, recovery and session-expiration handling. |
| [`MyZookeeper.cs`](../../../Registry/MyZookeeper.cs) / [`MyNacos.cs`](../../../Registry/MyNacos.cs) | Registry SDK queries, connection retries, and Nacos Naming notifications. |
| [`MultiMyZookeeperStorage.cs`](../../../Registry/MultiMyZookeeperStorage.cs) / [`MultiMyNacosStorage.cs`](../../../Registry/MultiMyNacosStorage.cs) | Connection reuse by address and reference counting. |
