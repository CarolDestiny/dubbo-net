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

using DubboNet.Clients;
using DubboNet.Clients.DataModle;
using DubboNet.DubboService;
using DubboNet.DubboService.DataModle;
using DubboNet.Registry;
using org.apache.zookeeper;
using org.apache.zookeeper.data;
using System.Collections;
using System.Reflection;

namespace UnitTestForDubboNet;

public sealed class ProviderSubscriptionLifetimeTest
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CompletedUnusedLookupsReleaseRoutingAndRecoveryState(bool unavailable)
    {
        using var fixture = new ClientFixture();
        fixture.Backend.Unavailable = unavailable;
        for (int i = 0; i < 128; i++)
            Assert.False(await fixture.Client.ReflushProviderAsync($"missing.Service{i}"));

        Assert.Equal(0, fixture.RoutingCount);
        Assert.Equal(0, fixture.RecoveryCount);
        int reads = fixture.Backend.Reads;
        fixture.Backend.Connected();
        Assert.Equal(reads, fixture.Backend.Reads);

        fixture.Backend.Unavailable = false;
        fixture.Backend.HasProvider = true;
        Assert.True(await fixture.Client.ReflushProviderAsync("missing.Service0"));
        Assert.True(fixture.Client.HasServiceDriver("missing.Service0"));
        Assert.Equal(2, fixture.RoutingCount);
    }

    [Fact]
    public async Task DriverEvictionReleasesOnlyTheRetiredServicesSubscriptions()
    {
        using var fixture = new ClientFixture();
        fixture.Backend.HasProvider = true;
        await fixture.Client.ReflushProviderAsync("demo.First");
        Assert.True(fixture.Client.HasServiceDriver("demo.First"));
        await fixture.Client.ReflushProviderAsync("demo.Second");

        Assert.False(fixture.Client.HasServiceDriver("demo.First"));
        Assert.True(fixture.Client.HasServiceDriver("demo.Second"));
        Assert.Equal(2, fixture.RoutingCount);
        int reads = fixture.Backend.Reads;
        await fixture.Registry.NotifyChangedAsync("/dubbo/demo.First/providers");
        Assert.Equal(reads, fixture.Backend.Reads);

        fixture.Backend.HasProvider = false;
        await fixture.Registry.NotifyChangedAsync("/dubbo/demo.Second/providers");
        Assert.True(fixture.Backend.Reads > reads);
        Assert.Equal(2, fixture.RoutingCount); // An empty but retained driver still needs recreation notifications.
        fixture.Backend.HasProvider = true;
        Assert.True(await fixture.Client.ReflushProviderAsync("demo.Second"));
        Assert.Equal(2, fixture.RoutingCount);
    }

    [Fact]
    public async Task MetadataOnlyConsumersKeepTheirProviderSubscription()
    {
        using var fixture = new ClientFixture();
        await Assert.ThrowsAsync<DubboMetadataException>(() =>
            fixture.Client.GetServiceMethodsMetadataAsync("demo.Metadata"));
        Assert.True(fixture.Client.HasCachedMetadata("demo.Metadata"));
        Assert.False(fixture.Client.HasServiceDriver("demo.Metadata"));
        Assert.Equal(2, fixture.RoutingCount);

        await fixture.Client.ReflushProviderAsync("demo.Unused");
        Assert.Equal(2, fixture.RoutingCount);
    }

    [Fact]
    public async Task CancelledCallerDoesNotLeaveSubscriptionsWhenItsSharedReadEventuallyCompletes()
    {
        using var fixture = new ClientFixture();
        fixture.Backend.Pause = new(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cancellation = new CancellationTokenSource();
        var invocation = new DubboInvocation("demo.Cancelled", "echo", new[] { "java.lang.String" }, new object[] { "hello" });
        Task query = fixture.Client.QueryAsync(invocation, cancellation.Token);
        await fixture.Backend.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        cancellation.Cancel();
        await query.WaitAsync(TimeSpan.FromSeconds(5));
        Task<ProviderRegistrySnapshot> pending = fixture.Discovery.GetProviderEndPointsAsync("demo.Cancelled");
        fixture.Backend.Pause.SetResult(null!);
        await pending.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(0, fixture.RoutingCount);
        Assert.Equal(0, fixture.RecoveryCount);
    }

    [Fact]
    public async Task ReleasingAnotherCallerDoesNotUnsubscribeAnOverlappingRead()
    {
        using var fixture = new ClientFixture();
        fixture.Backend.Pause = new(TaskCreationOptions.RunContinuationsAsynchronously);
        Task first = fixture.Client.ReflushProviderAsync("demo.Overlap");
        await fixture.Backend.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        using var cancellation = new CancellationTokenSource();
        Task cancelled = fixture.Client.QueryAsync(new DubboInvocation("demo.Overlap", "echo",
            new[] { "java.lang.String" }, new object[] { "hello" }), cancellation.Token);
        cancellation.Cancel();
        await cancelled.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(2, fixture.RoutingCount);
        fixture.Backend.Pause.SetResult(null!);
        await first.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, fixture.RoutingCount);
    }

    [Fact]
    public void SharedConnectionObserverDoesNotKeepAnUnusedClientAlive()
    {
        var backend = new Backend();
        WeakReference abandoned = CreateAbandonedClient(backend);
        for (int i = 0; i < 5 && abandoned.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
        }
        Assert.False(abandoned.IsAlive);
        backend.Connected();
    }

    [Fact]
    public async Task MetadataDiscoveryDoesNotHoldApplicationLockWhileStartingSharedLookup()
    {
        using var fixture = new ClientFixture();
        var adapterField = typeof(ProviderDiscovery).GetField("_adapter", BindingFlags.Instance | BindingFlags.NonPublic)!;
        ((IProviderRegistryAdapter)adapterField.GetValue(fixture.Discovery)!).Dispose();
        var adapter = new RecoveryReentrantAdapter(fixture);
        adapterField.SetValue(fixture.Discovery, adapter);

        var method = typeof(DubboClient).GetMethod("GetProviderEndPointsForMetadataAsync",
            BindingFlags.Instance | BindingFlags.NonPublic)!;
        var task = (Task<IReadOnlyList<DubboServiceEndPointInfo>>)method.Invoke(
            fixture.Client, new object[] { "demo.Reentrant" })!;
        IReadOnlyList<DubboServiceEndPointInfo> endpoints =
            await task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(12345, Assert.Single(endpoints).EndPoint.Port);
        Assert.True(adapter.LockAvailable, "Discovery factory blocked a recovery thread from entering the cleanup guard.");
    }

    [Fact]
    public void RegistryWatchDoesNotKeepDisposedClientAlive()
    {
        var backend = new Backend();
        WeakReference abandoned = CreateClientWithRegisteredWatch(backend);
        Assert.NotNull(backend.ExistsWatcher);
        for (int i = 0; i < 5 && abandoned.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
        }
        Assert.False(abandoned.IsAlive);
        GC.KeepAlive(backend); // The simulated shared SDK must outlive the collection check.
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static WeakReference CreateClientWithRegisteredWatch(Backend backend)
    {
        var client = new DubboClient("127.0.0.1:1", new DubboClient.DubboClientConf
        {
            ProviderDiscoveryMaxAttempts = 1
        });
        var discovery = (ProviderDiscovery)typeof(DubboClient)
            .GetField("_providerDiscovery", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(client)!;
        var adapter = typeof(ProviderDiscovery).GetField("_adapter",
            BindingFlags.Instance | BindingFlags.NonPublic)!;
        ((IProviderRegistryAdapter)adapter.GetValue(discovery)!).Dispose();
        adapter.SetValue(discovery, new ZooKeeperProviderRegistry(backend, "/dubbo/",
            new PassiveWatcher(), () => GC.KeepAlive(client)));
        client.ReflushProviderAsync("demo.Leaked").GetAwaiter().GetResult();
        client.Dispose();
        return new WeakReference(client);
    }

    private sealed class RecoveryReentrantAdapter : IProviderRegistryAdapter
    {
        private readonly ClientFixture _fixture;
        internal bool LockAvailable { get; private set; }
        internal RecoveryReentrantAdapter(ClientFixture fixture) => _fixture = fixture;
        public Task<ProviderRegistrySnapshot> GetSnapshotAsync(
            string serviceName, Func<ProviderRegistryChange, Task> onChanged)
        {
            object cleanupGuard = typeof(DubboClient).GetField("_providerSnapshotSequences",
                BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(_fixture.Client)!;
            var recoveryThread = new Thread(() =>
            {
                LockAvailable = Monitor.TryEnter(cleanupGuard, TimeSpan.FromSeconds(1));
                if (LockAvailable) Monitor.Exit(cleanupGuard);
            }) { IsBackground = true };
            recoveryThread.Start();
            Assert.True(recoveryThread.Join(TimeSpan.FromSeconds(5)));
            var endpoint = DubboServiceEndPointInfo.GetDubboServiceEndPointInfo(
                new Uri("tri://127.0.0.1:12345/demo.Reentrant"));
            return Task.FromResult(new ProviderRegistrySnapshot(
                serviceName, new[] { endpoint }, ProviderRegistrySnapshotState.Available));
        }
        public void Dispose() { }
    }

    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.NoInlining)]
    private static WeakReference CreateAbandonedClient(Backend backend)
    {
        var client = new DubboClient("127.0.0.1:1");
        var discovery = (ProviderDiscovery)typeof(DubboClient).GetField("_providerDiscovery",
            BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(client)!;
        var adapter = typeof(ProviderDiscovery).GetField("_adapter", BindingFlags.Instance | BindingFlags.NonPublic)!;
        ((IProviderRegistryAdapter)adapter.GetValue(discovery)!).Dispose();
        // Retain the real client through an adapter callback, just as the production
        // connection watcher does, and keep the shared connection alive in the test.
        adapter.SetValue(discovery, new ZooKeeperProviderRegistry(backend, "/dubbo/", new PassiveWatcher(),
            () => GC.KeepAlive(client)));
        return new WeakReference(client);
    }

    [Fact]
    public async Task CleanupCannotRemoveANewMetadataSubscriptionAfterCheckingInterest()
    {
        using var fixture = new ClientFixture();
        var gate = new CleanupGate(fixture.Registry);
        typeof(ProviderDiscovery).GetField("_adapter", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(fixture.Discovery, gate);
        var cleanup = Task.Run(() => typeof(DubboClient)
            .GetMethod("ReleaseUnusedProviderSubscription", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(fixture.Client, new object[] { "demo.MetadataRace" }));
        await gate.Releasing.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var metadataResult = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var metadataThread = new Thread(() =>
        {
            try
            {
                fixture.Client.GetServiceMethodsMetadataAsync("demo.MetadataRace").GetAwaiter().GetResult();
                metadataResult.SetResult(null);
            }
            catch (Exception exception)
            {
                metadataResult.SetResult(exception);
            }
        }) { IsBackground = true };
        try
        {
            metadataThread.Start();
            // Both orderings park this synchronous fake read behind cleanup: before
            // registration when serialized, or in its completion callback when racy.
            // Release cleanup only once the metadata consumer has reached that seam.
            Assert.True(SpinWait.SpinUntil(() => fixture.Client.HasCachedMetadata("demo.MetadataRace")
                && (metadataThread.ThreadState & ThreadState.WaitSleepJoin) != 0,
                TimeSpan.FromSeconds(5)), "Metadata lookup did not reach the cleanup race.");
        }
        finally
        {
            gate.Release.TrySetResult();
        }
        await cleanup.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.IsType<DubboMetadataException>(await metadataResult.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.True(fixture.Client.HasCachedMetadata("demo.MetadataRace"));
        Assert.Equal(2, fixture.RoutingCount);
        fixture.Backend.HasProvider = true;
        int reads = fixture.Backend.Reads;
        await fixture.Registry.NotifyChangedAsync("/dubbo/demo.MetadataRace/providers");
        Assert.True(fixture.Backend.Reads > reads);
    }

    private sealed class CleanupGate : IProviderRegistryAdapter, IProviderRegistrySubscriptionCleanup
    {
        private readonly ZooKeeperProviderRegistry _inner;
        internal TaskCompletionSource Releasing { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal CleanupGate(ZooKeeperProviderRegistry inner) => _inner = inner;
        public Task<ProviderRegistrySnapshot> GetSnapshotAsync(string service, Func<ProviderRegistryChange, Task> onChanged) =>
            _inner.GetSnapshotAsync(service, onChanged);
        public void ReleaseService(string service)
        {
            Releasing.TrySetResult();
            Release.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
            _inner.ReleaseService(service);
        }
        public void Dispose() => _inner.Dispose();
    }

    private sealed class ClientFixture : IDisposable
    {
        internal DubboClient Client { get; } = new("127.0.0.1:1", new DubboClient.DubboClientConf
        {
            TripleWireMode = TripleWireMode.Hessian2Wrapper,
            ProviderDiscoveryMaxAttempts = 1,
            MaintainServiceNum = 1
        });
        internal Backend Backend { get; } = new();
        internal ProviderDiscovery Discovery { get; }
        internal ZooKeeperProviderRegistry Registry { get; }
        internal int RoutingCount => ((IDictionary)Field(Registry, "_watchers")).Count;
        internal int RecoveryCount => ((ICollection<string>)Field(Registry, "_pendingWatchRecovery")).Count;
        internal ClientFixture()
        {
            Discovery = (ProviderDiscovery)Field(Client, "_providerDiscovery");
            var adapterField = typeof(ProviderDiscovery).GetField("_adapter", BindingFlags.Instance | BindingFlags.NonPublic)!;
            ((IProviderRegistryAdapter)adapterField.GetValue(Discovery)!).Dispose();
            Registry = new ZooKeeperProviderRegistry(Backend, "/dubbo/", new PassiveWatcher(), () => { });
            adapterField.SetValue(Discovery, Registry);
        }
        private static object Field(object instance, string name) => instance.GetType()
            .GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(instance)!;
        public void Dispose() => Client.Dispose();
    }

    private sealed class PassiveWatcher : Watcher
    {
        public override Task process(WatchedEvent @event) => Task.CompletedTask;
    }

    private sealed class Backend : IProviderZooKeeper, IProviderZooKeeperConnectionEvents
    {
        public bool IsConnected => true;
        public event Action<WatchedEvent>? ConnectionStateChanged;
        internal bool Unavailable { get; set; }
        internal bool HasProvider { get; set; }
        internal int Reads { get; private set; }
        internal TaskCompletionSource<Stat>? Pause { get; set; }
        internal TaskCompletionSource<bool> Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal Watcher? ExistsWatcher { get; private set; }
        internal Watcher? ChildrenWatcher { get; private set; }
        public async Task<Stat> ExistsAsync(string path, int retryTime, Watcher? watcher = null)
        {
            ExistsWatcher = watcher;
            Reads++;
            if (Unavailable) throw new IOException("registry temporarily unavailable");
            if (Pause != null)
            {
                Started.TrySetResult(true);
                return await Pause.Task;
            }
            return HasProvider ? new Stat(1, 2, 3, 4, 5, 6, 7, 8, 9, 1, 11) : null!;
        }
        public Task<IReadOnlyList<string>> GetChildrenAsync(string path, int retryTime, Watcher watcher)
        {
            ChildrenWatcher = watcher;
            return Task.FromResult<IReadOnlyList<string>>(HasProvider
                ? new[] { Uri.EscapeDataString($"tri://127.0.0.1:12345/{path.Split('/')[2]}") }
                : Array.Empty<string>());
        }
        internal void Connected()
        {
            var constructor = typeof(WatchedEvent).GetConstructors(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)
                .Single(c => c.GetParameters().Length == 3);
            object?[] args = constructor.GetParameters().Select(p =>
                p.ParameterType == typeof(Watcher.Event.EventType) ? (object)Watcher.Event.EventType.None :
                p.ParameterType == typeof(Watcher.Event.KeeperState) ? Watcher.Event.KeeperState.SyncConnected :
                null).ToArray();
            ConnectionStateChanged?.Invoke((WatchedEvent)constructor.Invoke(args));
        }
    }
}
