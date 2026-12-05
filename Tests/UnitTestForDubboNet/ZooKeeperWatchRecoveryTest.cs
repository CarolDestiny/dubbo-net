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

using DubboNet.Registry;
using org.apache.zookeeper;
using org.apache.zookeeper.data;

namespace UnitTestForDubboNet;

public sealed class ZooKeeperWatchRecoveryTest
{
    private const string Service = "demo.Service";
    private const string ProviderPath = "/dubbo/demo.Service/providers";

    [Theory]
    [InlineData("exists")]
    [InlineData("children-throw")]
    [InlineData("children-null")]
    public async Task ConsumedWatchIsRearmedAfterATransientRefreshFailure(string failure)
    {
        var backend = new OneShotZooKeeper();
        ProviderRegistrySnapshot? refreshed = null;
        ProviderDiscovery? discovery = null;
        discovery = ProviderDiscovery.ForZooKeeper(backend, "/dubbo/", new ConnectionWatcher(), () => { },
            async service => refreshed = await discovery!.GetProviderEndPointsAsync(service),
            new ProviderRegistryRetryPolicy(maxAttempts: 1));
        using (discovery)
        {
            Assert.Equal(ProviderRegistrySnapshotState.Available,
                (await discovery.GetProviderEndPointsAsync(Service)).State);
            backend.Children.Clear();
            backend.Children.Add(Uri.EscapeDataString("tri://127.0.0.1:23456/demo.Service"));
            backend.Failure = failure;
            await backend.EmitChildrenAsync();
            Assert.Equal(ProviderRegistrySnapshotState.Available, refreshed!.State);
            Assert.Equal(23456, Assert.Single(refreshed.EndPoints).EndPoint.Port);
            Assert.True(backend.HasChildrenWatch);

            backend.Children.Clear();
            await backend.EmitChildrenAsync();
            Assert.Equal(ProviderRegistrySnapshotState.Empty, refreshed.State);
            Assert.True(backend.HasChildrenWatch);
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task FailedWatchRepairIsRetriedOnConnectionRecovery(bool disconnected)
    {
        var backend = new OneShotZooKeeper();
        var connections = new ConnectionWatcher();
        ProviderRegistrySnapshot? refreshed = null;
        var recovered = new TaskCompletionSource<ProviderRegistrySnapshot>(TaskCreationOptions.RunContinuationsAsynchronously);
        ProviderDiscovery? discovery = null;
        discovery = ProviderDiscovery.ForZooKeeper(backend, "/dubbo/", connections, () => { },
            async service =>
            {
                refreshed = await discovery!.GetProviderEndPointsAsync(service);
                if (refreshed.State == ProviderRegistrySnapshotState.Empty) recovered.TrySetResult(refreshed);
            },
            new ProviderRegistryRetryPolicy(maxAttempts: 1));
        using (discovery)
        {
            await discovery.GetProviderEndPointsAsync(Service);
            backend.IsConnected = !disconnected;
            backend.ExistsFailures = disconnected ? 0 : 2; // lookup and best-effort repair both fail
            await backend.EmitChildrenAsync();
            Assert.Equal(ProviderRegistrySnapshotState.Unavailable, refreshed!.State);
            Assert.False(backend.HasChildrenWatch);

            backend.IsConnected = true;
            backend.Children.Clear();
            backend.NotifyConnected(); // no node watch remains to deliver this event
            Assert.Equal(ProviderRegistrySnapshotState.Empty,
                (await recovered.Task.WaitAsync(TimeSpan.FromSeconds(5))).State);
            Assert.Equal(1, backend.ConnectionListeners);
            Assert.True(backend.HasChildrenWatch);
        }
        Assert.Equal(0, backend.ConnectionListeners);
    }

    [Fact]
    public async Task RecoveryCallbackDoesNotReenterTheSharedLookup()
    {
        var backend = new OneShotZooKeeper();
        ProviderDiscovery? discovery = null;
        var callbackStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var nestedResult = new TaskCompletionSource<ProviderRegistrySnapshot>(TaskCreationOptions.RunContinuationsAsynchronously);
        int callbacks = 0;
        discovery = ProviderDiscovery.ForZooKeeper(backend, "/dubbo/", new ConnectionWatcher(), () =>
        {
            if (Interlocked.Exchange(ref callbacks, 1) != 0) return;
            callbackStarted.TrySetResult();
            _ = ReadNestedAsync();
        }, _ => Task.CompletedTask, new ProviderRegistryRetryPolicy(maxAttempts: 1));
        async Task ReadNestedAsync()
        {
            try
            {
                nestedResult.TrySetResult(await discovery!.GetProviderEndPointsAsync(Service));
            }
            catch (Exception exception)
            {
                nestedResult.TrySetException(exception);
            }
        }
        using (discovery)
        {
            Assert.Equal(ProviderRegistrySnapshotState.Available,
                (await discovery.GetProviderEndPointsAsync(Service)).State);
            await callbackStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ProviderRegistrySnapshotState.Available,
                (await nestedResult.Task.WaitAsync(TimeSpan.FromSeconds(5))).State);
        }
    }

    [Fact]
    public async Task SessionExpiryMarksActiveWatchesForRecovery()
    {
        var backend = new OneShotZooKeeper();
        ProviderDiscovery? discovery = null;
        var refreshed = new TaskCompletionSource<ProviderRegistrySnapshot>(TaskCreationOptions.RunContinuationsAsynchronously);
        discovery = ProviderDiscovery.ForZooKeeper(backend, "/dubbo/", new ConnectionWatcher(), () => { },
            async service => refreshed.TrySetResult(await discovery!.GetProviderEndPointsAsync(service)),
            new ProviderRegistryRetryPolicy(maxAttempts: 1));
        using (discovery)
        {
            Assert.Equal(ProviderRegistrySnapshotState.Available,
                (await discovery.GetProviderEndPointsAsync(Service)).State);
            backend.Children.Clear();
            backend.Children.Add(Uri.EscapeDataString("tri://127.0.0.1:23457/demo.Service"));
            backend.NotifyState(Watcher.Event.KeeperState.Expired);
            backend.NotifyConnected();
            ProviderRegistrySnapshot recovered = await refreshed.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(ProviderRegistrySnapshotState.Available, recovered.State);
            Assert.Equal(23457, Assert.Single(recovered.EndPoints).EndPoint.Port);
            Assert.True(backend.HasChildrenWatch);
        }
    }

    [Fact]
    public async Task InitialFailureStillRegistersWatchRoutingAndDisposalStopsDispatch()
    {
        var backend = new OneShotZooKeeper { ExistsFailures = 1 };
        int notifications = 0;
        var registry = new ZooKeeperProviderRegistry(backend, "/dubbo/", new ConnectionWatcher(), () => { });
        Assert.Equal(ProviderRegistrySnapshotState.Available,
            (await registry.GetSnapshotAsync(Service, _ => { notifications++; return Task.CompletedTask; })).State);
        await backend.EmitChildrenAsync();
        Assert.Equal(1, notifications);
        await registry.process(null!);
        registry.Dispose();
        await registry.process(Event(Watcher.Event.EventType.NodeChildrenChanged, ProviderPath));
        Assert.Equal(1, notifications);
    }

    [Fact]
    public void ProductionReaderSubscribesAndUnsubscribesDefaultSessionEvents()
    {
        using var zookeeper = new DubboNet.Clients.RegistryClient.MyZookeeper("127.0.0.1:1");
        var callbacks = typeof(DubboNet.Clients.RegistryClient.MyZookeeper).GetField("ConnectionStateChanged",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
        int before = (callbacks.GetValue(zookeeper) as Delegate)?.GetInvocationList().Length ?? 0;
        var discovery = new ProviderDiscovery(zookeeper, null!, "/dubbo/", new ConnectionWatcher(),
            _ => Task.CompletedTask, () => { });
        Assert.Equal(before + 1, ((Delegate)callbacks.GetValue(zookeeper)!).GetInvocationList().Length);
        discovery.Dispose();
        Assert.Equal(before, (callbacks.GetValue(zookeeper) as Delegate)?.GetInvocationList().Length ?? 0);
        int events = 0;
        zookeeper.ConnectionStateChanged += _ => events++;
        typeof(DubboNet.Clients.RegistryClient.MyZookeeper).GetMethod("ProcessDefaultWatcherEvent",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!
            .Invoke(zookeeper, new object[] { Event(Watcher.Event.EventType.None, null) });
        Assert.Equal(1, events);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task PermissionFailureRetainsRecoveryAfterAccessRestored(bool duringRepair)
    {
        var backend = new OneShotZooKeeper();
        ProviderRegistrySnapshot? refreshed = null;
        ProviderDiscovery? discovery = null;
        using (discovery = ProviderDiscovery.ForZooKeeper(backend, "/dubbo/", new ConnectionWatcher(), () => { },
            async service => refreshed = await discovery!.GetProviderEndPointsAsync(service),
            new ProviderRegistryRetryPolicy(maxAttempts: 1)))
        {
            Assert.Equal(ProviderRegistrySnapshotState.Available,
                (await discovery.GetProviderEndPointsAsync(Service)).State);
            backend.ExistsFailures = duringRepair ? 1 : 0;
            backend.Failure = "children-noauth";
            await backend.EmitChildrenAsync();
            Assert.Equal(ProviderRegistrySnapshotState.PermissionDenied, refreshed!.State);
            Assert.False(backend.HasChildrenWatch);
            backend.NotifyConnected();
            Assert.Equal(ProviderRegistrySnapshotState.Available, refreshed.State);
            Assert.True(backend.HasChildrenWatch);
        }
    }

    private static WatchedEvent Event(
        Watcher.Event.EventType type,
        string? path,
        Watcher.Event.KeeperState state = Watcher.Event.KeeperState.SyncConnected)
    {
        // ZooKeeperNetEx keeps its event constructors internal.
        var constructor = typeof(WatchedEvent).GetConstructors(
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)
            .Single(c => c.GetParameters().Length == 3);
        object?[] args = constructor.GetParameters().Select(p =>
            p.ParameterType == typeof(Watcher.Event.EventType) ? (object)type :
            p.ParameterType == typeof(Watcher.Event.KeeperState) ? state :
            (object?)path).ToArray();
        return (WatchedEvent)constructor.Invoke(args);
    }

    private sealed class ConnectionWatcher : Watcher
    {
        internal int Events { get; private set; }
        public override Task process(WatchedEvent @event) { Events++; return Task.CompletedTask; }
    }

    private sealed class OneShotZooKeeper : IProviderZooKeeper, IProviderZooKeeperConnectionEvents
    {
        public bool IsConnected { get; set; } = true;
        public event Action<WatchedEvent>? ConnectionStateChanged;
        internal int ConnectionListeners => ConnectionStateChanged?.GetInvocationList().Length ?? 0;
        internal void NotifyConnected() => NotifyState(Watcher.Event.KeeperState.SyncConnected);
        internal void NotifyState(Watcher.Event.KeeperState state) =>
            ConnectionStateChanged?.Invoke(Event(Watcher.Event.EventType.None, null, state));
        internal string? Failure { get; set; }
        internal int ExistsFailures { get; set; }
        internal List<string> Children { get; } = new()
        {
            Uri.EscapeDataString("tri://127.0.0.1:12345/demo.Service?group=demo&version=1.0.0")
        };
        internal Watcher? ChildrenWatcher { get; private set; }
        internal bool HasChildrenWatch => ChildrenWatcher != null;
        public Task<Stat> ExistsAsync(string path, int retryTime, Watcher? watcher = null)
        {
            Assert.Equal(0, retryTime);
            if (Failure == "exists") { Failure = null; throw new IOException("transient exists failure"); }
            if (ExistsFailures > 0) { ExistsFailures--; throw new IOException("transient exists failure"); }
            return Task.FromResult(IsConnected
                ? new Stat(1, 2, 3, 4, 5, 6, 7, 8, 9, Children.Count, 11) : null!);
        }
        public Task<IReadOnlyList<string>> GetChildrenAsync(string path, int retryTime, Watcher watcher)
        {
            Assert.Equal(0, retryTime);
            if (Failure == "children-noauth") { Failure = null; throw new KeeperException.NoAuthException(); }
            if (Failure == "children-throw") { Failure = null; throw new IOException("transient children failure"); }
            if (Failure == "children-null") { Failure = null; return Task.FromResult<IReadOnlyList<string>>(null!); }
            ChildrenWatcher = watcher; // only a successful server operation installs a watch
            return Task.FromResult<IReadOnlyList<string>>(Children.ToArray());
        }
        internal Task EmitChildrenAsync()
        {
            Watcher watcher = ChildrenWatcher ?? throw new InvalidOperationException("No children watch installed.");
            ChildrenWatcher = null; // ZooKeeper consumes this registration before delivering the event
            return watcher.process(Event(Watcher.Event.EventType.NodeChildrenChanged, ProviderPath));
        }
    }
}
