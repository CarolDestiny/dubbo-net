/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

using DubboNet.Clients.DataModle;
using DubboNet.Clients.RegistryClient;
using MyCommonHelper;
using org.apache.zookeeper;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

namespace DubboNet.Registry
{
    // Coordinates backend-neutral snapshots and invalidation notifications.
    // Callable provider state remains exclusively owned by the service driver.
    internal sealed class ProviderDiscovery : IDisposable
    {
        private sealed class ZooKeeperReader : IProviderZooKeeper, IProviderZooKeeperConnectionEvents
        {
            private readonly MyZookeeper _client;
            internal ZooKeeperReader(MyZookeeper client) => _client = client;
            public bool IsConnected => _client.IsConnected;
            public event Action<WatchedEvent> ConnectionStateChanged
            {
                add { _client.ConnectionStateChanged += value; }
                remove { _client.ConnectionStateChanged -= value; }
            }
            public Task<org.apache.zookeeper.data.Stat> ExistsAsync(
                string path,
                int retryTime,
                Watcher watcher = null) => _client.ExistsAsync(path, watcher, retryTime);
            public async Task<IReadOnlyList<string>> GetChildrenAsync(
                string path,
                int retryTime,
                Watcher watcher) =>
                (await _client.GetChildrenAsync(path, watcher, retryTime).ConfigureAwait(false))?.Children;
        }

        private readonly IProviderRegistryAdapter _adapter;
        private readonly Func<ProviderRegistryChange, Task> _onChanged;
        private readonly ProviderRegistryRetryPolicy _retryPolicy;
        private readonly Action<string> _onLookupCompleted;
        private readonly Func<Task> _afterLookupAsync;
        private readonly ConcurrentDictionary<string, Lazy<Task<ProviderRegistrySnapshot>>> _inFlight =
            new ConcurrentDictionary<string, Lazy<Task<ProviderRegistrySnapshot>>>(StringComparer.Ordinal);
        private readonly CancellationTokenSource _lifetime = new CancellationTokenSource();
        private int _disposed;
        private long _snapshotSequence;

        internal ProviderDiscovery(
            MyZookeeper zookeeper,
            MyNacos nacos,
            string rootPath,
            Watcher watcher,
            Func<string, Task> onRegistryChanged,
            Action onRegistryRecovered,
            ProviderRegistryRetryPolicy retryPolicy = null,
            Action<string> onLookupCompleted = null)
        {
            if ((zookeeper is null) == (nacos is null))
                throw new ArgumentException("Exactly one Provider registry is required.");
            if (string.IsNullOrWhiteSpace(rootPath))
                throw new ArgumentException("Provider registry root cannot be empty.", nameof(rootPath));
            if (onRegistryChanged == null)
                throw new ArgumentNullException(nameof(onRegistryChanged));

            _onLookupCompleted = onLookupCompleted;
            _onChanged = OnRegistryChangedAsync;
            _registryChanged = onRegistryChanged;
            _retryPolicy = retryPolicy ?? ProviderRegistryRetryPolicy.Default;
            if (nacos != null)
            {
                _adapter = new NacosProviderRegistry(nacos, rootPath);
            }
            else
            {
                _adapter = new ZooKeeperProviderRegistry(
                    new ZooKeeperReader(zookeeper),
                    rootPath,
                    watcher ?? throw new ArgumentNullException(nameof(watcher)),
                    onRegistryRecovered ?? throw new ArgumentNullException(nameof(onRegistryRecovered)));
            }
        }

        internal static ProviderDiscovery ForZooKeeper(
            IProviderZooKeeper zookeeper,
            string rootPath,
            Watcher watcher,
            Action onRegistryRecovered,
            Func<string, Task> onRegistryChanged = null,
            ProviderRegistryRetryPolicy retryPolicy = null) =>
            new ProviderDiscovery(
                new ZooKeeperProviderRegistry(
                    zookeeper,
                    rootPath,
                    watcher,
                    onRegistryRecovered),
                onRegistryChanged,
                retryPolicy);

        internal static ProviderDiscovery ForAdapter(
            IProviderRegistryAdapter adapter,
            Func<string, Task> onRegistryChanged,
            ProviderRegistryRetryPolicy retryPolicy = null,
            Func<Task> onLookupCompletedAsync = null) =>
            new ProviderDiscovery(adapter, onRegistryChanged, retryPolicy, onLookupCompletedAsync);

        private ProviderDiscovery(
            IProviderRegistryAdapter adapter,
            Func<string, Task> onRegistryChanged,
            ProviderRegistryRetryPolicy retryPolicy,
            Func<Task> onLookupCompletedAsync = null)
        {
            _adapter = adapter ?? throw new ArgumentNullException(nameof(adapter));
            _afterLookupAsync = onLookupCompletedAsync;
            _onChanged = OnRegistryChangedAsync;
            _registryChanged = onRegistryChanged;
            _retryPolicy = retryPolicy ?? ProviderRegistryRetryPolicy.Default;
        }

        private readonly Func<string, Task> _registryChanged;

        private Task OnRegistryChangedAsync(ProviderRegistryChange change)
        {
            if (IsDisposed || _registryChanged == null)
                return Task.CompletedTask;

            if (_inFlight.TryGetValue(change.ServiceName, out Lazy<Task<ProviderRegistrySnapshot>> pending))
            {
                // A one-shot notification can race the initial read. Do not let
                // coalescing turn that invalidation into the same stale snapshot;
                // evict this exact completed lookup before dispatching the refresh.
                // Subscription callbacks may run synchronously inside the Lazy's factory.
                // Queue the wait so they cannot recursively evaluate pending.Value.
                _ = Task.Run(() => DispatchAfterLookupAsync(pending, change.ServiceName));
                return Task.CompletedTask;
            }

            return DispatchRegistryChangedAsync(change.ServiceName);
        }

        private async Task DispatchAfterLookupAsync(
            Lazy<Task<ProviderRegistrySnapshot>> pending,
            string serviceName)
        {
            try
            {
                await pending.Value.ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                return;
            }
            catch (Exception exception)
            {
                // The invalidation is independent of the failed read. It still needs
                // a fresh lookup, otherwise this one-shot notification is lost.
                MyLogger.LogWarning(
                    $"[ProviderDiscovery] lookup before change refresh for {serviceName} failed: {exception.Message}");
            }
            finally
            {
                _inFlight.RemoveExact(
                    new KeyValuePair<string, Lazy<Task<ProviderRegistrySnapshot>>>(
                        serviceName,
                        pending));
            }
            await DispatchRegistryChangedAsync(serviceName).ConfigureAwait(false);
        }

        private async Task DispatchRegistryChangedAsync(string serviceName)
        {
            if (IsDisposed) return;
            try
            {
                await _registryChanged(serviceName).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                MyLogger.LogWarning(
                    $"[ProviderDiscovery] change callback for {serviceName} failed: {exception.Message}");
            }
        }

        internal bool HasPendingLookup(string serviceName) => _inFlight.ContainsKey(serviceName);

        internal void ReleaseService(string serviceName)
        {
            if (_adapter is IProviderRegistrySubscriptionCleanup subscriptions)
                subscriptions.ReleaseService(serviceName);
        }

        internal bool IsDisposed => Volatile.Read(ref _disposed) != 0;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0) return;
            _lifetime.Cancel();
            _adapter.Dispose();
        }

        internal async Task<ProviderRegistrySnapshot> GetProviderEndPointsAsync(
            string serviceName)
        {
            ThrowIfDisposed();
            Lazy<Task<ProviderRegistrySnapshot>> pending = _inFlight.GetOrAdd(
                serviceName,
                name => new Lazy<Task<ProviderRegistrySnapshot>>(
                    () => DiscoverAsync(name),
                    LazyThreadSafetyMode.ExecutionAndPublication));
            try
            {
                ProviderRegistrySnapshot result = await pending.Value.ConfigureAwait(false);
                ThrowIfDisposed();
                return result;
            }
            finally
            {
                _inFlight.RemoveExact(
                    new KeyValuePair<string, Lazy<Task<ProviderRegistrySnapshot>>>(
                        serviceName,
                        pending));
                _onLookupCompleted?.Invoke(serviceName);
                // Tests can start a fresh lookup before the caller applies this snapshot.
                if (_afterLookupAsync != null)
                    await _afterLookupAsync().ConfigureAwait(false);
            }
        }

        private async Task<ProviderRegistrySnapshot> DiscoverAsync(string serviceName)
        {
            if (string.IsNullOrEmpty(serviceName))
                throw new ArgumentNullException(nameof(serviceName));
            ProviderRegistrySnapshot snapshot = null;
            for (int attempt = 1; attempt <= _retryPolicy.MaxAttempts; attempt++)
            {
                ThrowIfDisposed();
                try
                {
                    snapshot = await _adapter.GetSnapshotAsync(serviceName, _onChanged)
                        .ConfigureAwait(false);
                }
                catch (ObjectDisposedException)
                {
                    throw;
                }
                catch (Exception exception)
                {
                    snapshot = new ProviderRegistrySnapshot(
                        serviceName,
                        Array.Empty<DubboServiceEndPointInfo>(),
                        ProviderRegistrySnapshotState.Unavailable,
                        $"Provider registry lookup failed: {exception.Message}");
                }
                if (snapshot == null || !snapshot.IsRetryable
                    || attempt == _retryPolicy.MaxAttempts)
                {
                    snapshot = snapshot ?? new ProviderRegistrySnapshot(
                        serviceName,
                        Array.Empty<DubboServiceEndPointInfo>(),
                        ProviderRegistrySnapshotState.Unavailable,
                        "Provider registry returned no snapshot.");
                    return new ProviderRegistrySnapshot(
                        snapshot.ServiceName, snapshot.EndPoints, snapshot.State,
                        snapshot.ErrorInfo, snapshot.Revision,
                        Interlocked.Increment(ref _snapshotSequence));
                }

                try
                {
                    await _retryPolicy.DelayBeforeRetryAsync(attempt, _lifetime.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (IsDisposed)
                {
                    throw new ObjectDisposedException(nameof(ProviderDiscovery));
                }
                ThrowIfDisposed();
            }

            return snapshot;
        }

        private void ThrowIfDisposed()
        {
            if (IsDisposed) throw new ObjectDisposedException(nameof(ProviderDiscovery));
        }
    }
}
