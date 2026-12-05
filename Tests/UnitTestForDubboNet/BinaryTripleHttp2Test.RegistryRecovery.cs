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
using DubboNet.DubboService.DataModle;
using DubboNet.Registry;
using DubboNet.Metadata;
using System.Collections;
using System.Reflection;
using System.Threading.Channels;

namespace UnitTestForDubboNet;

public partial class BinaryTripleHttp2Test
{
    [Theory]
    [InlineData((int)ProviderRegistrySnapshotState.Unavailable)]
    [InlineData((int)ProviderRegistrySnapshotState.PermissionDenied)]
    [InlineData((int)ProviderRegistrySnapshotState.InvalidRequest)]
    public async Task RegistryFailureKeepsTheCallableProvider(int stateValue)
    {
        var state = (ProviderRegistrySnapshotState)stateValue;
        await using var server = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(server.Port);
        await AssertSuccessfulCallAsync(fixture.Client);

        fixture.Registry.SetFailure(state);
        await fixture.Registry.NotifyAsync();
        await fixture.WaitForRefreshAsync();

        await AssertSuccessfulCallAsync(fixture.Client);
        Assert.Equal(2, server.Bodies.Count);
        Assert.Equal(state == ProviderRegistrySnapshotState.Unavailable ? 4 : 2, fixture.Registry.Reads);
    }

    [Fact]
    public async Task EmptyRegistryStopsOldCallsAndRecreationRoutesToTheNewProvider()
    {
        await using var oldProvider = await Server.StartAsync();
        await using var newProvider = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(oldProvider.Port);
        await AssertSuccessfulCallAsync(fixture.Client);

        fixture.Registry.SetFailure(ProviderRegistrySnapshotState.Empty);
        await fixture.Registry.NotifyAsync();
        await fixture.WaitForRefreshAsync();
        DubboRequestResult empty = await fixture.Client.QueryAsync(BinaryTripleTransportTest.Invocation)
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(empty.QuerySuccess);
        Assert.Contains("no provider", empty.ErrorMeaasge);
        Assert.Single(oldProvider.Bodies);
        Assert.Empty(newProvider.Bodies);

        fixture.Registry.SetProvider(newProvider.Port);
        await fixture.Registry.NotifyAsync();
        await fixture.WaitForRefreshAsync();
        await AssertSuccessfulCallAsync(fixture.Client);
        Assert.Single(oldProvider.Bodies);
        Assert.Single(newProvider.Bodies);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task InitialDiscoveryCannotInstallASnapshotSupersededBeforeDriverCreation(bool removed)
    {
        await using var oldProvider = await Server.StartAsync();
        await using var newProvider = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(oldProvider.Port);
        using var application = fixture.BeginApplication("demo.Service");
        RegistryRead pending = fixture.Registry.PauseNextRead();
        Task<ProviderRegistrySnapshot> lookup = fixture.DiscoverAsync("demo.Service");
        await pending.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        if (removed) fixture.Registry.SetFailure(ProviderRegistrySnapshotState.Empty);
        else fixture.Registry.SetProvider(newProvider.Port);
        await fixture.Registry.NotifyAsync();
        pending.Complete();
        ProviderRegistrySnapshot oldSnapshot = await lookup.WaitAsync(TimeSpan.FromSeconds(5));
        // Hold the first caller's application until the notification callback finishes.
        await fixture.WaitForRefreshAsync();
        Assert.Equal(!removed, fixture.Client.HasServiceDriver("demo.Service"));
        Assert.False(application.Apply(oldSnapshot));

        if (removed)
        {
            var result = await fixture.Client.QueryAsync(BinaryTripleTransportTest.Invocation)
                .WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(result.QuerySuccess);
            Assert.Contains("no provider", result.ErrorMeaasge);
            Assert.Empty(newProvider.Bodies);
        }
        else
        {
            await AssertSuccessfulCallAsync(fixture.Client);
            Assert.Single(newProvider.Bodies);
        }
        Assert.Empty(oldProvider.Bodies);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task NotificationsDuringAReadEventuallyRouteOnlyToTheLatestProvider(bool queryEmptyDriver)
    {
        await using var oldProvider = await Server.StartAsync();
        await using var newProvider = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(oldProvider.Port);
        await AssertSuccessfulCallAsync(fixture.Client);

        if (queryEmptyDriver)
        {
            fixture.Registry.SetFailure(ProviderRegistrySnapshotState.Empty);
            await fixture.Registry.NotifyAsync();
            await fixture.WaitForRefreshAsync();
            fixture.Registry.SetProvider(oldProvider.Port);
        }
        RegistryRead pending = fixture.Registry.PauseNextRead();
        Task refresh = queryEmptyDriver
            ? fixture.Client.QueryAsync(BinaryTripleTransportTest.Invocation)
            : fixture.Client.ReflushProviderAsync("demo.Service");
        await pending.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        fixture.Registry.SetProvider(newProvider.Port);
        await fixture.Registry.NotifyAsync();
        await fixture.Registry.NotifyAsync();
        pending.Complete();
        await refresh.WaitAsync(TimeSpan.FromSeconds(5));
        await fixture.WaitForRefreshAsync();
        await fixture.WaitForRefreshAsync();

        // A call already awaiting discovery may dispatch before the notification refresh.
        // Once both paths finish, every new call must use the replacement provider.
        int oldCalls = oldProvider.Bodies.Count;
        int newCalls = newProvider.Bodies.Count;
        await AssertSuccessfulCallAsync(fixture.Client);
        Assert.Equal(oldCalls, oldProvider.Bodies.Count);
        Assert.Equal(newCalls + 1, newProvider.Bodies.Count);
        Assert.Equal(queryEmptyDriver ? 3 : 2, oldProvider.Bodies.Count + newProvider.Bodies.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DelayedCallerCannotReplaceOrClearANewerProvider(bool staleEmpty)
    {
        await using var oldProvider = await Server.StartAsync();
        await using var newProvider = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(oldProvider.Port);
        await AssertSuccessfulCallAsync(fixture.Client);
        using var application = fixture.BeginApplication("demo.Service");
        if (staleEmpty) fixture.Registry.SetFailure(ProviderRegistrySnapshotState.Empty);
        ProviderRegistrySnapshot oldSnapshot = await fixture.DiscoverAsync("demo.Service");
        fixture.Registry.SetProvider(newProvider.Port);
        await fixture.Registry.NotifyAsync();
        await fixture.WaitForRefreshAsync();
        // Model a continuation resuming after a newer snapshot has been applied, independent
        // of SynchronizationContext capture. Retain the real application's lifetime throughout.
        Assert.False(application.Apply(oldSnapshot));
        Assert.Equal(1, fixture.SnapshotApplications.Count);
        application.Dispose();
        Assert.Empty(fixture.SnapshotApplications);

        int registryReads = fixture.Registry.Reads;
        await AssertSuccessfulCallAsync(fixture.Client);
        Assert.Equal(registryReads, fixture.Registry.Reads);
        Assert.Single(oldProvider.Bodies);
        Assert.Single(newProvider.Bodies);
    }

    [Fact]
    public async Task RecoveryCanBeRetriedAfterARefreshThrows()
    {
        await using var server = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(server.Port);
        await AssertSuccessfulCallAsync(fixture.Client);
        RegistryRead pending = fixture.Registry.PauseNextRead();
        Task recovery = fixture.Client.ReLoadDubboDriverCollection();
        await pending.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        pending.Fail(new InvalidOperationException("injected registry failure"));
        await recovery.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Empty(fixture.SnapshotApplications);

        fixture.Registry.SetFailure(ProviderRegistrySnapshotState.Empty);
        await fixture.Client.ReLoadDubboDriverCollection().WaitAsync(TimeSpan.FromSeconds(5));
        DubboRequestResult result = await fixture.Client.QueryAsync(BinaryTripleTransportTest.Invocation);
        Assert.False(result.QuerySuccess);
        Assert.Single(server.Bodies);
    }

    [Fact]
    public async Task ConcurrentRecoverySignalsShareOneRefresh()
    {
        await using var server = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(server.Port);
        await AssertSuccessfulCallAsync(fixture.Client);
        RegistryRead pending = fixture.Registry.PauseNextRead();
        Task recovery = fixture.Client.ReLoadDubboDriverCollection();
        await pending.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.WhenAll(Enumerable.Range(0, 8)
            .Select(_ => fixture.Client.ReLoadDubboDriverCollection()))
            .WaitAsync(TimeSpan.FromSeconds(5));
        pending.Complete();
        await recovery.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(2, fixture.Registry.Reads);
        await AssertSuccessfulCallAsync(fixture.Client);
        Assert.Equal(2, server.Bodies.Count);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task EmptyProviderDiscoveryDoesNotPoisonMetadataRecovery(bool readTypes)
    {
        using var fixture = new RegistryRecoveryClient(12345);
        int probes = 0;
        fixture.SetTelnetLoader((service, providers) =>
        {
            probes++;
            if (providers.Count == 0)
                return Task.FromResult(DubboTelnetMetadataResult.Failure("no active provider"));
            return Task.FromResult(DubboTelnetMetadataResult.Success(new[]
            {
                new DubboMethodMetadata
                {
                    ServiceName = service, Name = "echo", ReturnType = "java.lang.String",
                    ParameterTypes = new[] { "java.lang.String" }
                }
            }));
        });
        fixture.Registry.SetFailure(ProviderRegistrySnapshotState.Empty);
        DubboMetadataException error = await Assert.ThrowsAsync<DubboMetadataException>(async () =>
        {
            if (readTypes) await fixture.Client.GetServiceTypesMetadataAsync("demo.Service");
            else await fixture.Client.GetServiceMethodsMetadataAsync("demo.Service");
        });
        Assert.Contains("no provider", error.Message);
        Assert.DoesNotContain("Every reported provider release is below", error.Message);
        Assert.Equal(0, probes);

        fixture.Registry.SetProvider(12345);
        var methods = await fixture.Client.GetServiceMethodsMetadataAsync("demo.Service");
        Assert.Equal("echo", Assert.Single(methods).Name);
        Assert.Equal(1, probes);
    }

    [Theory]
    [InlineData((int)ProviderRegistrySnapshotState.Empty)]
    [InlineData((int)ProviderRegistrySnapshotState.Unavailable)]
    [InlineData((int)ProviderRegistrySnapshotState.PermissionDenied)]
    [InlineData((int)ProviderRegistrySnapshotState.InvalidRequest)]
    public async Task UnregisteredServicesDoNotRetainSnapshotWatermarks(int state)
    {
        using var fixture = new RegistryRecoveryClient(12345);
        fixture.Registry.SetFailure((ProviderRegistrySnapshotState)state);
        for (int i = 0; i < 64; i++)
        {
            var invocation = new DubboInvocation($"missing.Service{i}", "echo",
                new[] { "java.lang.String" }, new object[] { "hello" });
            Assert.False((await fixture.Client.QueryAsync(invocation)).QuerySuccess);
        }
        Assert.Empty(fixture.SnapshotApplications);
    }

    [Fact]
    public async Task SnapshotWatermarksAreReleasedOnSuccessFailureAndDisposal()
    {
        await using var server = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(server.Port);
        await AssertSuccessfulCallAsync(fixture.Client);
        Assert.Empty(fixture.SnapshotApplications);

        RegistryRead failing = fixture.Registry.PauseNextRead();
        Task refresh = fixture.Client.ReflushProviderAsync("demo.Service");
        await failing.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, fixture.SnapshotApplications.Count);
        failing.Fail(new InvalidOperationException("injected registry failure"));
        await Assert.ThrowsAsync<InvalidOperationException>(() => refresh);
        Assert.Empty(fixture.SnapshotApplications);

        RegistryRead pending = fixture.Registry.PauseNextRead();
        refresh = fixture.Client.ReflushProviderAsync("demo.Service");
        await pending.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        fixture.Dispose();
        Assert.Empty(fixture.SnapshotApplications);
        pending.Complete();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => refresh);
        Assert.Empty(fixture.SnapshotApplications);
    }

    [Fact]
    public async Task CancelledDiscoveryReleasesItsSnapshotWatermark()
    {
        using var fixture = new RegistryRecoveryClient(12345);
        RegistryRead pending = fixture.Registry.PauseNextRead();
        using var cancellation = new CancellationTokenSource();
        Task<DubboRequestResult> query = fixture.Client.QueryAsync(BinaryTripleTransportTest.Invocation, cancellation.Token);
        await pending.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, fixture.SnapshotApplications.Count);
        cancellation.Cancel();
        try
        {
            DubboRequestResult result = await query.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(result.QuerySuccess);
            Assert.Contains("canceled by caller", result.ErrorMeaasge);
            Assert.Empty(fixture.SnapshotApplications);
        }
        finally
        {
            pending.Complete();
        }
    }

    [Fact]
    public async Task NotificationCannotCreateADriverAfterTheOnlyBusinessLookupIsCancelled()
    {
        const string service = "demo.Service";
        const string retainedService = "demo.Retained";
        TimeSpan deadline = TimeSpan.FromSeconds(5);
        using var fixture = new RegistryRecoveryClient(12345, maintainServiceNum: 1);
        Assert.True(fixture.Drivers.AddDubboServiceDriver(retainedService, new List<DubboServiceEndPointInfo>()));
        var retained = Assert.Single(fixture.Drivers.Cast<DubboServiceDriver>());
        typeof(DubboServiceDriver).GetField("_lastActivateTicks", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(retained, 1L);

        // Hold the initial result after removing its shared lookup but before the business
        // caller can apply it. The notification can now start a genuinely fresh read.
        var readyForNotification = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseInitialLookup = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var discovery = typeof(DubboClient).GetField("_providerDiscovery", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(fixture.Client)!;
        typeof(ProviderDiscovery).GetField("_onLookupCompleted", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(discovery, (Action<string>)(_ =>
            {
                if (readyForNotification.TrySetResult())
                    releaseInitialLookup.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
            }));

        RegistryRead initial = fixture.Registry.PauseNextRead();
        using var cancel = new CancellationTokenSource();
        Task<DubboRequestResult> query = fixture.Client.QueryAsync(BinaryTripleTransportTest.Invocation, cancel.Token);
        RegistryRead? notificationRead = null;
        Task? notification = null;
        try
        {
            await initial.Started.Task.WaitAsync(deadline);
            notificationRead = fixture.Registry.PauseNextRead();
            initial.Complete();
            await readyForNotification.Task.WaitAsync(deadline);
            notification = fixture.Registry.NotifyAsync();
            await notificationRead.Started.Task.WaitAsync(deadline);

            cancel.Cancel();
            var result = await query.WaitAsync(deadline);
            Assert.False(result.QuerySuccess);
            Assert.Contains("canceled by caller", result.ErrorMeaasge);
            Assert.False(fixture.Client.HasServiceDriver(service));
        }
        finally
        {
            cancel.Cancel();
            initial.Complete();
            releaseInitialLookup.TrySetResult();
            notificationRead?.Complete();
            if (notification != null) await notification.WaitAsync(deadline);
        }

        await fixture.WaitForRefreshAsync();
        Assert.False(fixture.Client.HasServiceDriver(service));
        Assert.Same(retained, Assert.Single(fixture.Drivers.Cast<DubboServiceDriver>()));
        Assert.Empty(fixture.SnapshotApplications);
    }

    [Fact]
    public async Task ACancelledCallerCanPublishTheNewerSnapshotForAnotherCaller()
    {
        const string service = "demo.Service";
        using var fixture = new RegistryRecoveryClient(12345);
        using var waiting = fixture.BeginApplication(service);
        var older = await fixture.DiscoverAsync(service);
        fixture.Registry.SetProvider(12346);
        using var cancellation = new CancellationTokenSource();
        using var completing = fixture.BeginApplication(service, cancellation.Token);
        var newer = await fixture.DiscoverAsync(service);
        cancellation.Cancel();

        Assert.True(completing.Apply(newer));
        Assert.False(waiting.Apply(older));
        var driver = Assert.Single(fixture.Drivers.Cast<DubboServiceDriver>());
        Assert.Equal(12346, Assert.Single(driver.InnerActuatorSuites.Values).EndPoint.Port);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RepeatedlySupersededDiscoveryHasABoundedQueryBudget(bool emptyDriver)
    {
        await using var server = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(server.Port);
        if (emptyDriver)
        {
            await AssertSuccessfulCallAsync(fixture.Client);
            fixture.Registry.SetFailure(ProviderRegistrySnapshotState.Empty);
            await fixture.Client.ReflushProviderAsync("demo.Service");
        }
        fixture.Registry.SetProvider(server.Port);
        // Pin the live application watermark ahead of every new read to model a
        // notification winning each race, without relying on thread scheduling.
        using var application = fixture.BeginApplication("demo.Service");
        application.SetWatermark(long.MaxValue);
        fixture.Registry.AsyncReads = true;
        int before = fixture.Registry.Reads;
        using var cancellation = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            DubboRequestResult result = await fixture.Client.QueryAsync(
                BinaryTripleTransportTest.Invocation, cancellation.Token);
            Assert.False(result.QuerySuccess);
            Assert.Contains("after 3 attempts", result.ErrorMeaasge);
            Assert.Equal(3, fixture.Registry.Reads - before);
            Assert.Equal(emptyDriver ? 1 : 0, server.Bodies.Count);
        }
        finally
        {
            application.Dispose();
        }
        Assert.Empty(fixture.SnapshotApplications);
        await AssertSuccessfulCallAsync(fixture.Client);
    }

    private static async Task AssertSuccessfulCallAsync(DubboClient client)
    {
        DubboRequestResult<string> result = await client.QueryAsync<string>(BinaryTripleTransportTest.Invocation)
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(result.QuerySuccess, result.ErrorMeaasge);
        Assert.Equal("ok", result.ResultModle);
    }

    private sealed class SnapshotApplication : IDisposable
    {
        private readonly RegistryRecoveryClient _fixture;
        private readonly string _service;
        private readonly CancellationToken _cancellation;
        internal object State { get; }
        private bool _disposed;
        internal SnapshotApplication(RegistryRecoveryClient fixture, string service, CancellationToken cancellation)
        {
            _fixture = fixture;
            _service = service;
            _cancellation = cancellation;
            State = typeof(DubboClient).GetMethod("BeginProviderSnapshotApplication",
                BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(fixture.Client, new object[] { service, cancellation })!;
        }
        internal bool Apply(ProviderRegistrySnapshot snapshot) => (bool)typeof(DubboClient)
            .GetMethod("TryApplyProviderSnapshot", BindingFlags.Instance | BindingFlags.NonPublic)!
            .Invoke(_fixture.Client, new object[] { _service, snapshot, State, false })!;
        internal void SetWatermark(long sequence) => State.GetType()
            .GetField("LatestSequence", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(State, sequence);
        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            typeof(DubboClient).GetMethod("EndProviderSnapshotApplication",
                BindingFlags.Instance | BindingFlags.NonPublic)!.Invoke(_fixture.Client, new[] { _service, State, _cancellation });
        }
    }

    private sealed class RegistryRecoveryClient : IDisposable
    {
        private readonly Channel<bool> _refreshes = Channel.CreateUnbounded<bool>();
        internal DubboClient Client { get; }
        internal ControlledRegistry Registry { get; } = new();

        internal RegistryRecoveryClient(int port, TripleWireMode wireMode = TripleWireMode.Hessian2Wrapper,
            int maintainServiceNum = 20)
        {
            Registry.SetProvider(port);
            Client = new DubboClient("127.0.0.1:1", new DubboClient.DubboClientConf
            {
                TripleWireMode = wireMode,
                DubboRequestTimeout = 5000,
                MaintainServiceNum = maintainServiceNum
            });
            // Only the external registry is replaced; all routing and HTTP/2 dispatch is real.
            FieldInfo field = typeof(DubboClient).GetField("_providerDiscovery",
                BindingFlags.Instance | BindingFlags.NonPublic)!;
            ((ProviderDiscovery)field.GetValue(Client)!).Dispose();
            var onChanged = (Func<string, Task>)Delegate.CreateDelegate(typeof(Func<string, Task>), Client,
                typeof(DubboClient).GetMethod("HandleProviderRegistryChangedAsync",
                    BindingFlags.Instance | BindingFlags.NonPublic)!);
            field.SetValue(Client, ProviderDiscovery.ForAdapter(Registry, async service =>
            {
                try
                {
                    await onChanged(service);
                    _refreshes.Writer.TryWrite(true);
                }
                catch (Exception error)
                {
                    _refreshes.Writer.TryComplete(error);
                    throw;
                }
            }, new ProviderRegistryRetryPolicy(delayAsync: _ => Task.CompletedTask, nextJitter: () => 0.5)));
        }

        internal SnapshotApplication BeginApplication(string service, CancellationToken cancellation = default) =>
            new(this, service, cancellation);
        internal Task<ProviderRegistrySnapshot> DiscoverAsync(string service) => ((ProviderDiscovery)
            typeof(DubboClient).GetField("_providerDiscovery", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(Client)!).GetProviderEndPointsAsync(service);
        internal DubboDriverCollection Drivers => (DubboDriverCollection)typeof(DubboClient)
            .GetField("_dubboDriverCollection", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Client)!;
        internal void SetMetadataExists(Func<string, Task<bool>> exists)
        {
            object manager = typeof(DubboClient).GetField("_metadataManager",
                BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Client)!;
            typeof(DubboMetadataManager).GetField("_metadataExists",
                BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(manager, exists);
        }

        internal void SetMetadataCenterLoader(Func<string, byte[]> loader)
        {
            var metadataField = typeof(DubboClient).GetField("_metadataManager", BindingFlags.Instance | BindingFlags.NonPublic)!;
            ((IDisposable)metadataField.GetValue(Client)!).Dispose();
            var connection = (DubboNet.Clients.RegistryClient.MyZookeeper)typeof(DubboClient)
                .GetField("_metadataMyZookeeper", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Client)!;
            var stat = new org.apache.zookeeper.data.Stat(1, 2, 3, 4, 5, 6, 7, 8, 9, 1, 11);
            metadataField.SetValue(Client, new DubboMetadataManager(connection, "/dubbo",
                async service => (await DiscoverAsync(service)).EndPoints,
                (_, _) => Task.FromResult(DubboTelnetMetadataResult.Failure("not needed")),
                (_, _) => Task.FromResult(stat),
                (path, _) =>
                {
                    var result = (org.apache.zookeeper.DataResult)System.Runtime.CompilerServices.RuntimeHelpers
                        .GetUninitializedObject(typeof(org.apache.zookeeper.DataResult));
                    typeof(org.apache.zookeeper.DataResult).GetField("Data")!.SetValue(result, loader(path));
                    typeof(org.apache.zookeeper.NodeResult).GetField("Stat")!.SetValue(result, stat);
                    return Task.FromResult(result);
                }));
        }

        internal IDictionary SnapshotApplications => (IDictionary)typeof(DubboClient)
            .GetField("_providerSnapshotSequences", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(Client)!;

        internal void SetTelnetLoader(Func<string, IReadOnlyList<DubboServiceEndPointInfo>,
            Task<DubboTelnetMetadataResult>> loader)
        {
            object manager = typeof(DubboClient).GetField("_metadataManager",
                BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(Client)!;
            typeof(DubboMetadataManager).GetField("_telnetMetadataLoader",
                BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(manager, loader);
        }

        internal async Task WaitForRefreshAsync() =>
            await _refreshes.Reader.ReadAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));

        public void Dispose() => Client.Dispose();
    }

    private sealed class RegistryRead
    {
        private readonly ProviderRegistrySnapshot _snapshot;
        private readonly TaskCompletionSource<ProviderRegistrySnapshot> _completion =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal Task<ProviderRegistrySnapshot> Result => _completion.Task;
        internal RegistryRead(ProviderRegistrySnapshot snapshot) => _snapshot = snapshot;
        internal void Complete() => _completion.TrySetResult(_snapshot);
        internal void Fail(Exception error) => _completion.TrySetException(error);
    }

    private sealed class ControlledRegistry : IProviderRegistryAdapter
    {
        private ProviderRegistrySnapshot _snapshot = null!;
        private Func<ProviderRegistryChange, Task> _onChanged = null!;
        private RegistryRead? _nextRead;
        private int _reads;
        internal int Reads => Volatile.Read(ref _reads);
        internal bool AsyncReads { get; set; }
        internal Func<string, Exception?>? ReadFailure { get; set; }

        internal void SetProvider(int port, string parameters = "") => _snapshot = new ProviderRegistrySnapshot("demo.Service",
            new[] { DubboServiceEndPointInfo.GetDubboServiceEndPointInfo(new Uri(
                $"tri://127.0.0.1:{port}/demo.Service?group=demo&version=1.0.0&timeout=5000{parameters}")) },
            ProviderRegistrySnapshotState.Available);

        internal void SetFailure(ProviderRegistrySnapshotState state) =>
            _snapshot = new ProviderRegistrySnapshot("demo.Service", Array.Empty<DubboServiceEndPointInfo>(),
                state, state == ProviderRegistrySnapshotState.Empty ? "no provider" : "registry read failed");

        internal RegistryRead PauseNextRead()
        {
            var read = new RegistryRead(_snapshot);
            Assert.Null(Interlocked.CompareExchange(ref _nextRead, read, null));
            return read;
        }

        public async Task<ProviderRegistrySnapshot> GetSnapshotAsync(string serviceName,
            Func<ProviderRegistryChange, Task> onChanged)
        {
            Interlocked.Increment(ref _reads);
            if (ReadFailure?.Invoke(serviceName) is Exception error) throw error;
            _onChanged = onChanged;
            RegistryRead? read = Interlocked.Exchange(ref _nextRead, null);
            if (read == null)
            {
                if (AsyncReads) await Task.Yield();
                return _snapshot;
            }
            read.Started.TrySetResult();
            return await read.Result.ConfigureAwait(false);
        }

        internal Task NotifyAsync() => _onChanged(new ProviderRegistryChange("demo.Service"));
        public void Dispose() => Interlocked.Exchange(ref _nextRead, null)?.Fail(new ObjectDisposedException(nameof(ControlledRegistry)));
    }
}
