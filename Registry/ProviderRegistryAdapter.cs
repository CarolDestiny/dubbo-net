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
using Nacos.V2.Exceptions;
using org.apache.zookeeper;
using org.apache.zookeeper.data;
using System;
using System.Collections.Generic;
using System.Net;
using System.Threading.Tasks;

namespace DubboNet.Registry
{
    internal interface IProviderRegistryAdapter : IDisposable
    {
        Task<ProviderRegistrySnapshot> GetSnapshotAsync(
            string serviceName,
            Func<ProviderRegistryChange, Task> onChanged);
    }

    // Optional local subscription cleanup; releasing routing does not issue SDK requests.
    internal interface IProviderRegistrySubscriptionCleanup
    {
        void ReleaseService(string serviceName);
    }

    internal enum ProviderRegistrySnapshotState
    {
        Available,
        Empty,
        Unavailable,
        InvalidRequest,
        PermissionDenied
    }

    internal enum ProviderRegistryChangeKind
    {
        SnapshotInvalidated
    }

    internal sealed class ProviderRegistryChange
    {
        internal ProviderRegistryChange(
            string serviceName,
            ProviderRegistryChangeKind kind = ProviderRegistryChangeKind.SnapshotInvalidated,
            long? revision = null)
        {
            ServiceName = serviceName;
            Kind = kind;
            Revision = revision;
        }

        internal string ServiceName { get; }
        internal ProviderRegistryChangeKind Kind { get; }
        internal long? Revision { get; }
    }

    internal sealed class ProviderRegistrySnapshot
    {
        internal ProviderRegistrySnapshot(
            string serviceName,
            IReadOnlyList<DubboServiceEndPointInfo> endPoints,
            ProviderRegistrySnapshotState state,
            string errorInfo = null,
            long? revision = null,
            long discoverySequence = 0)
        {
            ServiceName = serviceName;
            EndPoints = endPoints ?? Array.Empty<DubboServiceEndPointInfo>();
            State = state;
            ErrorInfo = errorInfo;
            Revision = revision;
            DiscoverySequence = discoverySequence;
        }

        internal string ServiceName { get; }
        internal IReadOnlyList<DubboServiceEndPointInfo> EndPoints { get; }
        internal ProviderRegistrySnapshotState State { get; }
        internal string ErrorInfo { get; }
        internal long? Revision { get; }
        // Assigned by discovery, independently of backend revisions, before consumers resume.
        internal long DiscoverySequence { get; }

        // Empty is a valid registry answer: the service is known, but no
        // provider is currently registered. Only an unavailable backend is
        // safe to retry; invalid requests and authorization failures are
        // terminal sentinels for this lookup.
        internal bool IsUsable =>
            State == ProviderRegistrySnapshotState.Available
            || State == ProviderRegistrySnapshotState.Empty;

        internal bool IsRetryable => State == ProviderRegistrySnapshotState.Unavailable;
    }

    // Narrow ZooKeeper read surface. The adapter owns URL normalization and
    // converts one-shot child watches into backend-neutral invalidations.
    internal interface IProviderZooKeeper
    {
        bool IsConnected { get; }
        // Retry counts are explicit to keep per-request retries from multiplying
        // the snapshot-level retry policy owned by ProviderDiscovery.
        Task<Stat> ExistsAsync(string path, int retryTime, Watcher watcher = null);
        Task<IReadOnlyList<string>> GetChildrenAsync(string path, int retryTime, Watcher watcher);
    }

    // Optional default-session notifications; node watchers alone cannot observe reconnection
    // once all one-shot subscriptions have been consumed.
    internal interface IProviderZooKeeperConnectionEvents
    {
        event Action<WatchedEvent> ConnectionStateChanged;
    }

    internal interface IProviderChangeWatch
    {
        Task NotifyChangedAsync(string path);
    }

    internal sealed class ZooKeeperProviderRegistry : Watcher, IProviderRegistryAdapter, IProviderChangeWatch, IProviderRegistrySubscriptionCleanup
    {
        private sealed class WatchRegistration
        {
            internal string ServiceName { get; set; }
            internal Func<ProviderRegistryChange, Task> Callback { get; set; }
        }

        private sealed class WeakRegistryWatcher : Watcher, IProviderChangeWatch
        {
            private readonly WeakReference<ZooKeeperProviderRegistry> _owner;

            internal WeakRegistryWatcher(ZooKeeperProviderRegistry owner) =>
                _owner = new WeakReference<ZooKeeperProviderRegistry>(owner);

            public override Task process(WatchedEvent @event)
            {
                return _owner.TryGetTarget(out ZooKeeperProviderRegistry owner)
                    ? owner.process(@event)
                    : Task.CompletedTask;
            }

            public Task NotifyChangedAsync(string path) =>
                _owner.TryGetTarget(out ZooKeeperProviderRegistry owner)
                    ? owner.NotifyChangedAsync(path)
                    : Task.CompletedTask;

            internal void NotifyRecovery()
            {
                if (_owner.TryGetTarget(out ZooKeeperProviderRegistry owner))
                    owner.NotifyRegistryRecovered();
            }
        }

        // The shared connection must not keep an abandoned client alive through
        // this adapter's watcher and callbacks. This observer owns only a weak target.
        private sealed class ConnectionObserver
        {
            private readonly WeakReference<ZooKeeperProviderRegistry> _owner;
            private readonly IProviderZooKeeperConnectionEvents _events;

            internal ConnectionObserver(ZooKeeperProviderRegistry owner, IProviderZooKeeperConnectionEvents events)
            {
                _owner = new WeakReference<ZooKeeperProviderRegistry>(owner);
                _events = events;
                _events.ConnectionStateChanged += OnEvent;
            }

            private void OnEvent(WatchedEvent change)
            {
                if (_owner.TryGetTarget(out var owner)) owner.OnDefaultConnectionEvent(change);
                else Dispose();
            }

            internal void Dispose() => _events.ConnectionStateChanged -= OnEvent;
        }

        private readonly ConnectionObserver _connectionObserver;
        private readonly IProviderZooKeeper _zookeeper;
        private readonly WeakRegistryWatcher _registryWatcher;
        private readonly string _rootPath;
        private readonly Watcher _connectionWatcher;
        private readonly Action _onRegistryRecovered;
        private readonly object _syncRoot = new object();
        private readonly Dictionary<string, WatchRegistration> _watchers =
            new Dictionary<string, WatchRegistration>(StringComparer.Ordinal);
        private readonly HashSet<string> _pendingWatchRecovery = new HashSet<string>(StringComparer.Ordinal);
        private bool _disposed;
        private bool _recoverySignaled;
        private long _watchGeneration;

        internal ZooKeeperProviderRegistry(
            IProviderZooKeeper zookeeper,
            string rootPath,
            Watcher connectionWatcher,
            Action onRegistryRecovered)
        {
            _zookeeper = zookeeper ?? throw new ArgumentNullException(nameof(zookeeper));
            _registryWatcher = new WeakRegistryWatcher(this);
            _rootPath = rootPath ?? throw new ArgumentNullException(nameof(rootPath));
            _connectionWatcher = connectionWatcher ?? throw new ArgumentNullException(nameof(connectionWatcher));
            _onRegistryRecovered = onRegistryRecovered ?? throw new ArgumentNullException(nameof(onRegistryRecovered));
            if (_zookeeper is IProviderZooKeeperConnectionEvents connectionEvents)
                _connectionObserver = new ConnectionObserver(this, connectionEvents);
        }

        public override Task process(WatchedEvent @event)
        {
            if (@event == null) return Task.CompletedTask;
            lock (_syncRoot)
            {
                if (_disposed) return Task.CompletedTask;
            }
            if (@event.getState() == Event.KeeperState.SyncConnected
                && (@event.get_Type() == Event.EventType.NodeChildrenChanged
                    || @event.get_Type() == Event.EventType.NodeDeleted
                    || @event.get_Type() == Event.EventType.NodeCreated))
            {
                return NotifyChangedAsync(@event.getPath());
            }
            return ForwardConnectionEventAsync(@event);
        }

        private async Task ForwardConnectionEventAsync(WatchedEvent @event)
        {
            if (@event.get_Type() == Event.EventType.None
                && (@event.getState() == Event.KeeperState.Disconnected
                    || @event.getState() == Event.KeeperState.Expired
                    || @event.getState() == Event.KeeperState.AuthFailed))
                MarkAllWatchesPending();
            await _connectionWatcher.process(@event).ConfigureAwait(false);
            if (@event.get_Type() != Event.EventType.None
                || @event.getState() != Event.KeeperState.SyncConnected)
                return;
            await RecoverPendingWatchesAsync().ConfigureAwait(false);
        }

        private void OnDefaultConnectionEvent(WatchedEvent @event)
        {
            if (@event == null || @event.get_Type() != Event.EventType.None)
                return;

            if (@event.getState() == Event.KeeperState.Disconnected
                || @event.getState() == Event.KeeperState.AuthFailed
                || @event.getState() == Event.KeeperState.Expired)
            {
                _ = ForwardConnectionEventSafelyAsync(@event);
            }
            else if (@event.getState() == Event.KeeperState.SyncConnected)
            {
                _ = ForwardConnectionEventSafelyAsync(@event);
            }
        }

        private void MarkAllWatchesPending()
        {
            lock (_syncRoot)
            {
                if (_disposed) return;
                _recoverySignaled = false;
                _watchGeneration++;
                foreach (WatchRegistration registration in _watchers.Values)
                    _pendingWatchRecovery.Add(registration.ServiceName);
            }
        }

        private async Task ForwardConnectionEventSafelyAsync(WatchedEvent @event)
        {
            try
            {
                await ForwardConnectionEventAsync(@event).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                MyLogger.LogWarning($"[ProviderWatchRecovery] connection event failed: {exception.Message}");
            }
        }

        private async Task RecoverPendingWatchesAsync()
        {
            var pending = new List<WatchRegistration>();
            lock (_syncRoot)
            {
                if (_disposed) return;
                foreach (string service in _pendingWatchRecovery)
                    if (_watchers.TryGetValue($"{_rootPath}{service}{ZooKeeperRegistryPaths.ProvidersSuffix}", out var registration))
                        pending.Add(registration);
            }
            foreach (WatchRegistration registration in pending)
            {
                try
                {
                    await registration.Callback(new ProviderRegistryChange(registration.ServiceName))
                        .ConfigureAwait(false);
                }
                catch (Exception error)
                {
                    MyLogger.LogWarning($"[ProviderWatchRecovery] {registration.ServiceName}: {error.Message}");
                }
            }
        }

        public async Task NotifyChangedAsync(string path)
        {
            WatchRegistration registration;
            lock (_syncRoot)
            {
                if (_disposed) return;
                if (string.IsNullOrEmpty(path) || !_watchers.TryGetValue(path, out registration))
                {
                    MyLogger.LogDebug($"[ProviderWatch] No registered service for path '{path}'.");
                    return;
                }
            }
            await registration.Callback(
                new ProviderRegistryChange(registration.ServiceName)).ConfigureAwait(false);
        }

        public void ReleaseService(string serviceName)
        {
            lock (_syncRoot)
            {
                _watchers.Remove($"{_rootPath}{serviceName}");
                _watchers.Remove($"{_rootPath}{serviceName}{ZooKeeperRegistryPaths.ProvidersSuffix}");
                _pendingWatchRecovery.Remove(serviceName);
            }
        }

        public void Dispose()
        {
            lock (_syncRoot)
            {
                if (_disposed) return;
                _disposed = true;
                _watchers.Clear();
                _pendingWatchRecovery.Clear();
            }
            _connectionObserver?.Dispose();
        }

        public async Task<ProviderRegistrySnapshot> GetSnapshotAsync(
            string serviceName,
            Func<ProviderRegistryChange, Task> onChanged)
        {
            ThrowIfDisposed();
            if (onChanged == null) throw new ArgumentNullException(nameof(onChanged));
            if (string.IsNullOrWhiteSpace(serviceName))
                return Failure(serviceName, ProviderRegistrySnapshotState.InvalidRequest,
                    "Provider service name cannot be empty.");

            string servicePath = $"{_rootPath}{serviceName}";
            string providerPath = servicePath + ZooKeeperRegistryPaths.ProvidersSuffix;
            try
            {
                org.apache.zookeeper.common.PathUtils.validatePath(servicePath);
                org.apache.zookeeper.common.PathUtils.validatePath(providerPath);
            }
            catch (ArgumentException error)
            {
                return Failure(serviceName, ProviderRegistrySnapshotState.InvalidRequest, error.Message);
            }

            // Retain routing even if the first network read fails. No parent
            // listing is required: an existence watch works on a missing path.
            RegisterWatch(servicePath, serviceName, onChanged);
            RegisterWatch(providerPath, serviceName, onChanged);
            long watchGeneration;
            lock (_syncRoot) watchGeneration = _watchGeneration;
            ProviderRegistrySnapshot snapshot = await ReadSnapshotAsync(serviceName, onChanged)
                .ConfigureAwait(false);
            if (snapshot.IsRetryable)
            {
                lock (_syncRoot)
                {
                    if (_disposed) throw new ObjectDisposedException(nameof(ZooKeeperProviderRegistry));
                    _pendingWatchRecovery.Add(serviceName);
                }
                if (_zookeeper.IsConnected)
                {
                    // Repair is already a registry read. Publish its result when it
                    // succeeds so a consumed one-shot notification cannot leave stale
                    // routes waiting indefinitely for another event or reconnection.
                    ProviderRegistrySnapshot repaired = await ReadSnapshotAsync(serviceName, onChanged)
                        .ConfigureAwait(false);
                    if (!repaired.IsRetryable) snapshot = repaired;
                }
            }
            // A terminal failure stops immediate retries, but does not prove that
            // the consumed watch was reinstalled. Retry on reconnection until a usable read.
            lock (_syncRoot)
            {
                if (_disposed) throw new ObjectDisposedException(nameof(ZooKeeperProviderRegistry));
                if (snapshot.IsUsable && watchGeneration == _watchGeneration)
                    _pendingWatchRecovery.Remove(serviceName);
                else
                    _pendingWatchRecovery.Add(serviceName);
            }
            return snapshot;
        }

        private async Task<ProviderRegistrySnapshot> ReadSnapshotAsync(
            string serviceName,
            Func<ProviderRegistryChange, Task> onChanged)
        {
            ThrowIfDisposed();
            if (onChanged == null) throw new ArgumentNullException(nameof(onChanged));
            if (string.IsNullOrWhiteSpace(serviceName))
                return Failure(serviceName, ProviderRegistrySnapshotState.InvalidRequest,
                    "Provider service name cannot be empty.");

            string fullPath = $"{_rootPath}{serviceName}{ZooKeeperRegistryPaths.ProvidersSuffix}";
            try
            {
                Stat stat = await _zookeeper
                    .ExistsAsync(fullPath, retryTime: 0, watcher: _registryWatcher).ConfigureAwait(false);
                if (stat == null)
                {
                    return Failure(serviceName,
                        _zookeeper.IsConnected ? ProviderRegistrySnapshotState.Empty : ProviderRegistrySnapshotState.Unavailable,
                        $"no provider in [{serviceName}]");
                }

                if (stat.getNumChildren() > 0)
                    QueueRegistryRecovered();
                RegisterWatch(fullPath, serviceName, onChanged);
                IReadOnlyList<string> children = await _zookeeper
                    .GetChildrenAsync(fullPath, retryTime: 0, watcher: _registryWatcher)
                    .ConfigureAwait(false);
                if (children == null)
                {
                    // A provider node can disappear after Exists succeeds but
                    // before GetChildren completes. Confirm the disappearance and
                    // re-arm its existence watch instead of misreporting a
                    // transient backend outage.
                    Stat current = await _zookeeper
                        .ExistsAsync(fullPath, retryTime: 0, watcher: _registryWatcher)
                        .ConfigureAwait(false);
                    return current == null
                        ? Failure(serviceName, ProviderRegistrySnapshotState.Empty,
                            $"no provider in [{serviceName}]")
                        : Failure(serviceName, ProviderRegistrySnapshotState.Unavailable,
                            $"GetChildrenAsync error [{serviceName}]");
                }

                List<DubboServiceEndPointInfo> endPoints = new List<DubboServiceEndPointInfo>();
                foreach (string child in children)
                {
                    if (!child.StartsWith("dubbo%3A%2F%2F", StringComparison.Ordinal)
                        && !child.StartsWith("tri%3A%2F%2F", StringComparison.Ordinal))
                    {
                        MyLogger.LogWarning($"[GetSeviceProviderEndPoints] childrenResult.Children formate error {child}");
                        continue;
                    }

                    string providerUrl = System.Web.HttpUtility.UrlDecode(child, System.Text.Encoding.UTF8);
                    if (!Uri.TryCreate(providerUrl, UriKind.Absolute, out Uri endpointUri))
                    {
                        MyLogger.LogWarning($"[GetSeviceProviderEndPoints] Uri.TryCreate error {child}");
                        continue;
                    }
                    if (!IPAddress.TryParse(endpointUri.Host, out _))
                    {
                        MyLogger.LogWarning($"[GetSeviceProviderEndPoints] IPAddress.TryParse error {child}");
                        continue;
                    }
                    if (endpointUri.Port <= 0)
                    {
                        MyLogger.LogWarning($"[GetSeviceProviderEndPoints] Invalid provider port {child}");
                        continue;
                    }
                    endPoints.Add(DubboServiceEndPointInfo.GetDubboServiceEndPointInfo(endpointUri));
                }

                return new ProviderRegistrySnapshot(
                    serviceName,
                    endPoints,
                    endPoints.Count == 0
                        ? ProviderRegistrySnapshotState.Empty
                        : ProviderRegistrySnapshotState.Available,
                    endPoints.Count == 0 && children.Count == 0
                        ? $"no provider endpoint in [{serviceName}]"
                        : null);
            }
            catch (ArgumentException exception)
            {
                return Failure(serviceName, ProviderRegistrySnapshotState.InvalidRequest,
                    $"can not get [{serviceName}] from ZooKeeper: {exception.Message}");
            }
            catch (KeeperException.BadArgumentsException exception)
            {
                return Failure(serviceName, ProviderRegistrySnapshotState.InvalidRequest,
                    $"can not get [{serviceName}] from ZooKeeper: {exception.Message}");
            }
            catch (KeeperException.NoAuthException exception)
            {
                return Failure(serviceName, ProviderRegistrySnapshotState.PermissionDenied,
                    $"can not get [{serviceName}] from ZooKeeper: {exception.Message}");
            }
            catch (KeeperException.AuthFailedException exception)
            {
                return Failure(serviceName, ProviderRegistrySnapshotState.PermissionDenied,
                    $"can not get [{serviceName}] from ZooKeeper: {exception.Message}");
            }
            catch (Exception exception)
            {
                return Failure(serviceName, ProviderRegistrySnapshotState.Unavailable,
                    $"can not get [{serviceName}] from ZooKeeper: {exception.Message}");
            }
        }

        private void QueueRegistryRecovered()
        {
            lock (_syncRoot)
            {
                if (_disposed || _recoverySignaled) return;
                _recoverySignaled = true;
            }
            // Do not run recovery inside a shared Lazy factory. The queued work also
            // holds only the weak watcher, so it cannot retain a disposed client.
            WeakRegistryWatcher watcher = _registryWatcher;
            _ = Task.Run(() => watcher.NotifyRecovery());
        }

        private void NotifyRegistryRecovered()
        {
            lock (_syncRoot)
                if (_disposed) return;
            try
            {
                _onRegistryRecovered();
            }
            catch (Exception exception)
            {
                MyLogger.LogWarning($"[ProviderWatchRecovery] registry recovery callback failed: {exception.Message}");
            }
        }

        private void RegisterWatch(
            string path,
            string serviceName,
            Func<ProviderRegistryChange, Task> callback)
        {
            lock (_syncRoot)
            {
                if (_disposed) throw new ObjectDisposedException(nameof(ZooKeeperProviderRegistry));
                _watchers[path] = new WatchRegistration
                {
                    ServiceName = serviceName,
                    Callback = callback
                };
            }
        }

        private void ThrowIfDisposed()
        {
            lock (_syncRoot)
            {
                if (_disposed) throw new ObjectDisposedException(nameof(ZooKeeperProviderRegistry));
            }
        }

        private static ProviderRegistrySnapshot Failure(
            string serviceName,
            ProviderRegistrySnapshotState state,
            string errorInfo) =>
            new ProviderRegistrySnapshot(
                serviceName,
                Array.Empty<DubboServiceEndPointInfo>(),
                state,
                errorInfo);
    }

    internal sealed class NacosProviderRegistry : IProviderRegistryAdapter
    {
        private readonly MyNacos _nacos;
        private readonly string _group;
        private volatile bool _disposed;

        internal NacosProviderRegistry(MyNacos nacos, string group)
        {
            _nacos = nacos ?? throw new ArgumentNullException(nameof(nacos));
            _group = group ?? throw new ArgumentNullException(nameof(group));
        }

        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            _nacos.RemoveSubscriber(this);
        }

        public async Task<ProviderRegistrySnapshot> GetSnapshotAsync(
            string serviceName,
            Func<ProviderRegistryChange, Task> onChanged)
        {
            if (_disposed) throw new ObjectDisposedException(nameof(NacosProviderRegistry));
            if (onChanged == null) throw new ArgumentNullException(nameof(onChanged));
            try
            {
                IReadOnlyList<DubboServiceEndPointInfo> endPoints =
                    await _nacos.GetProviderEndPointsAsync(
                        serviceName,
                        _group,
                        this,
                        service => onChanged(new ProviderRegistryChange(service))).ConfigureAwait(false);
                if (endPoints == null || endPoints.Count == 0)
                    return Failure(serviceName, ProviderRegistrySnapshotState.Empty,
                        $"no healthy provider endpoint for [{serviceName}] in Nacos group " +
                        $"[{MyNacos.NormalizeGroup(_group, NacosRegistryDefaults.DefaultGroup)}]");
                return new ProviderRegistrySnapshot(
                    serviceName,
                    endPoints,
                    ProviderRegistrySnapshotState.Available);
            }
            catch (NacosException exception)
            {
                ProviderRegistrySnapshotState state = exception.ErrorCode == NacosException.NO_RIGHT
                    ? ProviderRegistrySnapshotState.PermissionDenied
                    : exception.ErrorCode == NacosException.INVALID_PARAM
                        || exception.ErrorCode == NacosException.CLIENT_INVALID_PARAM
                        ? ProviderRegistrySnapshotState.InvalidRequest
                        : ProviderRegistrySnapshotState.Unavailable;
                return Failure(serviceName, state,
                    $"can not get [{serviceName}] from Nacos: {exception.Message}");
            }
            catch (Exception exception)
            {
                return Failure(serviceName, ProviderRegistrySnapshotState.Unavailable,
                    $"can not get [{serviceName}] from Nacos: {exception.Message}");
            }
        }

        private static ProviderRegistrySnapshot Failure(
            string serviceName,
            ProviderRegistrySnapshotState state,
            string errorInfo) =>
            new ProviderRegistrySnapshot(
                serviceName,
                Array.Empty<DubboServiceEndPointInfo>(),
                state,
                errorInfo);
    }
}
