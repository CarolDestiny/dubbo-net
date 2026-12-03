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

    internal sealed class ZooKeeperProviderRegistry : Watcher, IProviderRegistryAdapter, IProviderChangeWatch
    {
        private sealed class WatchRegistration
        {
            internal string ServiceName { get; set; }
            internal Func<ProviderRegistryChange, Task> Callback { get; set; }
        }

        private readonly IProviderZooKeeper _zookeeper;
        private readonly string _rootPath;
        private readonly Watcher _connectionWatcher;
        private readonly Action _onRegistryRecovered;
        private readonly object _syncRoot = new object();
        private readonly Dictionary<string, WatchRegistration> _watchers =
            new Dictionary<string, WatchRegistration>(StringComparer.Ordinal);
        private readonly HashSet<string> _pendingWatchRecovery = new HashSet<string>(StringComparer.Ordinal);
        private bool _disposed;

        internal ZooKeeperProviderRegistry(
            IProviderZooKeeper zookeeper,
            string rootPath,
            Watcher connectionWatcher,
            Action onRegistryRecovered)
        {
            _zookeeper = zookeeper ?? throw new ArgumentNullException(nameof(zookeeper));
            _rootPath = rootPath ?? throw new ArgumentNullException(nameof(rootPath));
            _connectionWatcher = connectionWatcher ?? throw new ArgumentNullException(nameof(connectionWatcher));
            _onRegistryRecovered = onRegistryRecovered ?? throw new ArgumentNullException(nameof(onRegistryRecovered));
            if (_zookeeper is IProviderZooKeeperConnectionEvents connectionEvents)
                connectionEvents.ConnectionStateChanged += OnDefaultConnectionEvent;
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
            await _connectionWatcher.process(@event).ConfigureAwait(false);
            if (@event.get_Type() != Event.EventType.None
                || @event.getState() != Event.KeeperState.SyncConnected)
                return;
            await RecoverPendingWatchesAsync().ConfigureAwait(false);
        }

        private void OnDefaultConnectionEvent(WatchedEvent @event)
        {
            if (@event?.get_Type() == Event.EventType.None
                && @event.getState() == Event.KeeperState.SyncConnected)
                _ = RecoverPendingWatchesAsync();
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

        public void Dispose()
        {
            lock (_syncRoot)
            {
                if (_disposed) return;
                _disposed = true;
                _watchers.Clear();
                _pendingWatchRecovery.Clear();
            }
            if (_zookeeper is IProviderZooKeeperConnectionEvents connectionEvents)
                connectionEvents.ConnectionStateChanged -= OnDefaultConnectionEvent;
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

            // Retain routing even if the very first network read fails.
            string servicePath = $"{_rootPath}{serviceName}";
            string providerPath = servicePath + ZooKeeperRegistryPaths.ProvidersSuffix;
            RegisterWatch(servicePath, serviceName, onChanged);
            RegisterWatch(providerPath, serviceName, onChanged);
            ProviderRegistrySnapshot snapshot = await ReadSnapshotAsync(serviceName, onChanged)
                .ConfigureAwait(false);
            if (snapshot.IsRetryable)
            {
                lock (_syncRoot)
                {
                    if (_disposed) throw new ObjectDisposedException(nameof(ZooKeeperProviderRegistry));
                    _pendingWatchRecovery.Add(serviceName);
                }
                await TryRearmWatchAsync(servicePath, providerPath).ConfigureAwait(false);
            }
            else
            {
                lock (_syncRoot) _pendingWatchRecovery.Remove(serviceName);
            }
            return snapshot;
        }

        // This is subscription repair, not another snapshot retry: preserve the original failure
        // and its shared retry budget. Exists alone cannot watch provider child-list changes.
        private async Task TryRearmWatchAsync(string servicePath, string providerPath)
        {
            if (!_zookeeper.IsConnected) return;
            try
            {
                ThrowIfDisposed();
                Stat provider = await _zookeeper.ExistsAsync(providerPath, retryTime: 0, watcher: this)
                    .ConfigureAwait(false);
                string childrenPath = providerPath;
                if (provider == null)
                {
                    Stat service = await _zookeeper.ExistsAsync(servicePath, retryTime: 0, watcher: this)
                        .ConfigureAwait(false);
                    if (service == null) return;
                    childrenPath = servicePath;
                }
                var children = await _zookeeper.GetChildrenAsync(childrenPath, retryTime: 0, watcher: this)
                    .ConfigureAwait(false);
                if (children == null)
                    MyLogger.LogWarning($"[ProviderWatchRecovery] Could not re-arm children watch for '{childrenPath}'.");
            }
            catch (Exception error)
            {
                MyLogger.LogWarning($"[ProviderWatchRecovery] '{providerPath}': {error.Message}; awaiting retry or reconnection.");
            }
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
            string servicePathForLookup = $"{_rootPath}{serviceName}";
            try
            {
                Stat stat = await _zookeeper
                    .ExistsAsync(fullPath, retryTime: 0).ConfigureAwait(false);
                if (stat == null)
                {
                    if (!_zookeeper.IsConnected)
                        return Failure(serviceName, ProviderRegistrySnapshotState.Unavailable,
                            $"can not get [{serviceName}] that _zookeeper can not connect");

                    // Check once without a watch, then install an existence watch
                    // in a second request. This closes the race where the service
                    // is created between the two operations: an existing service
                    // can proceed through its children, while a missing service
                    // retains a NodeCreated watch for a later refresh.
                    await _zookeeper
                        .ExistsAsync(servicePathForLookup, retryTime: 0).ConfigureAwait(false);
                    RegisterWatch(servicePathForLookup, serviceName, onChanged);
                    Stat serviceStat = await _zookeeper
                        .ExistsAsync(servicePathForLookup, retryTime: 0, watcher: this)
                        .ConfigureAwait(false);
                    if (serviceStat == null)
                    {
                        return Failure(serviceName, ProviderRegistrySnapshotState.Empty,
                            $"no provider in [{serviceName}]");
                    }

                    // The provider node may have been created while the service
                    // existence watch was being installed. Read the service
                    // children so the current state is not lost.
                    IReadOnlyList<string> serviceChildren = await _zookeeper
                        .GetChildrenAsync(servicePathForLookup, retryTime: 0, watcher: this)
                        .ConfigureAwait(false);
                    if (serviceChildren == null)
                    {
                        return Failure(serviceName, ProviderRegistrySnapshotState.Unavailable,
                            $"GetChildrenAsync error [{serviceName}]");
                    }

                    stat = await _zookeeper
                        .ExistsAsync(fullPath, retryTime: 0).ConfigureAwait(false);
                    if (stat == null)
                    {
                        return Failure(serviceName, ProviderRegistrySnapshotState.Empty,
                            $"no provider in [{serviceName}]");
                    }
                }

                if (stat.getNumChildren() > 0)
                    _onRegistryRecovered();
                RegisterWatch(fullPath, serviceName, onChanged);
                IReadOnlyList<string> children = await _zookeeper
                    .GetChildrenAsync(fullPath, retryTime: 0, watcher: this)
                    .ConfigureAwait(false);
                if (children == null)
                {
                    // A provider node can disappear after Exists succeeds but
                    // before GetChildren completes. Confirm the disappearance and
                    // re-arm its existence watch instead of misreporting a
                    // transient backend outage.
                    Stat current = await _zookeeper
                        .ExistsAsync(fullPath, retryTime: 0, watcher: this)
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
