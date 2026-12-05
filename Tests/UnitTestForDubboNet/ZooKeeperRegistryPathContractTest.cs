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
using DubboNet.Clients.RegistryClient;
using DubboNet.DubboService;
using DubboNet.Registry;
using org.apache.zookeeper;
using org.apache.zookeeper.data;

namespace UnitTestForDubboNet
{
    public class ZooKeeperRegistryPathContractTest
    {
        private sealed class FakeProviderZooKeeper : IProviderZooKeeper
        {
            public bool IsConnected { get; set; } = true;
            public Dictionary<string, Stat> Nodes { get; } = new();
            public List<string> ExistingPaths { get; } = new();
            public List<int> ExistsRetryTimes { get; } = new();
            public List<string>? Children { get; set; } = new();
            public Watcher? ReceivedWatcher { get; private set; }
            public Watcher? ExistenceWatcher { get; private set; }
            public List<string> ExistenceWatchPaths { get; } = new();
            public Func<string, Task<IReadOnlyList<string>>>? ChildrenReader { get; set; }
            public string? LastChildrenPath { get; private set; }
            public int ChildrenReads { get; private set; }
            public List<int> ChildrenRetryTimes { get; } = new();

            public Task<Stat> ExistsAsync(string path, int retryTime, Watcher? watcher = null)
            {
                ExistingPaths.Add(path);
                ExistsRetryTimes.Add(retryTime);
                if (watcher != null)
                {
                    ExistenceWatcher = watcher;
                    ExistenceWatchPaths.Add(path);
                }
                Nodes.TryGetValue(path, out Stat? stat);
                return Task.FromResult(stat!);
            }

            public Task<IReadOnlyList<string>> GetChildrenAsync(string path, int retryTime, Watcher watcher)
            {
                ChildrenReads++;
                ChildrenRetryTimes.Add(retryTime);
                LastChildrenPath = path;
                ReceivedWatcher = watcher;
                return ChildrenReader != null
                    ? ChildrenReader(path)
                    : Task.FromResult<IReadOnlyList<string>>(Children!);
            }
        }

        [Fact]
        public async Task MissingProvidersDoesNotRequireListingTheInterfaceNode()
        {
            var backend = new FakeProviderZooKeeper();
            backend.Nodes["/apps/com.foo.Service"] = NodeWithChildren(1);
            backend.ChildrenReader = path => throw new KeeperException.NoAuthException();
            using var discovery = ProviderDiscovery.ForZooKeeper(backend, "/apps/",
                new DubboClientZookeeperWatcher(null!), () => { });

            var result = await discovery.GetProviderEndPointsAsync("com.foo.Service");

            Assert.Equal(ProviderRegistrySnapshotState.Empty, result.State);
            Assert.Equal(0, backend.ChildrenReads);
            Assert.Contains("/apps/com.foo.Service/providers", backend.ExistenceWatchPaths);
        }

        [Fact]
        public async Task SuccessfulWatchRepairReturnsTheReplacementSnapshot()
        {
            var backend = new FakeProviderZooKeeper();
            backend.Nodes["/apps/com.foo.Service/providers"] = NodeWithChildren(1);
            backend.ChildrenReader = _ => backend.ChildrenReads == 1
                ? throw new IOException("last snapshot read failed")
                : Task.FromResult<IReadOnlyList<string>>(new[] { Uri.EscapeDataString("tri://127.0.0.1:50051/com.foo.Service") });
            using var discovery = ProviderDiscovery.ForZooKeeper(backend, "/apps/",
                new DubboClientZookeeperWatcher(null!), () => { },
                retryPolicy: new ProviderRegistryRetryPolicy(maxAttempts: 1));

            var result = await discovery.GetProviderEndPointsAsync("com.foo.Service");

            Assert.Equal(ProviderRegistrySnapshotState.Available, result.State);
            Assert.Equal(50051, Assert.Single(result.EndPoints).EndPoint.Port);
        }

        [Theory]
        [InlineData("bad//Service")]
        [InlineData("bad/../Service")]
        [InlineData("bad\u0001Service")]
        public async Task InvalidComposedPathsDoNotRegisterOrRead(string service)
        {
            var backend = new FakeProviderZooKeeper();
            using var discovery = ProviderDiscovery.ForZooKeeper(backend, "/apps/",
                new DubboClientZookeeperWatcher(null!), () => { },
                retryPolicy: new ProviderRegistryRetryPolicy(delayAsync: _ => throw new Exception("must not retry")));
            var result = await discovery.GetProviderEndPointsAsync(service);
            Assert.Equal(ProviderRegistrySnapshotState.InvalidRequest, result.State);
            Assert.Empty(backend.ExistingPaths);
            Assert.Empty(backend.ExistenceWatchPaths);
        }

        [Fact]
        public async Task ServicePathMistakeDoesNotOverwriteOrReleaseAnotherServicesWatch()
        {
            const string service = "com.foo.Service";
            const string providerPath = "/apps/com.foo.Service/providers";
            var backend = new FakeProviderZooKeeper();
            using var registry = new ZooKeeperProviderRegistry(backend, "/apps/",
                new DubboClientZookeeperWatcher(null!), () => { });
            int notifications = 0;
            await registry.GetSnapshotAsync(service, _ => { notifications++; return Task.CompletedTask; });

            string mistakenService = service + "/providers";
            var rejected = await registry.GetSnapshotAsync(mistakenService, _ => Task.CompletedTask);
            registry.ReleaseService(mistakenService);
            await registry.NotifyChangedAsync(providerPath);

            Assert.Equal(ProviderRegistrySnapshotState.InvalidRequest, rejected.State);
            Assert.Equal(new[] { providerPath }, backend.ExistenceWatchPaths);
            Assert.Equal(1, notifications);
        }

        [Fact]
        public async Task SdkLocalArgumentErrorsAreNotRetryable()
        {
            var backend = new FakeProviderZooKeeper();
            backend.Nodes["/apps/com.foo.Service/providers"] = NodeWithChildren(1);
            backend.ChildrenReader = _ => throw new ArgumentException("invalid SDK path");
            using var discovery = ProviderDiscovery.ForZooKeeper(backend, "/apps/",
                new DubboClientZookeeperWatcher(null!), () => { },
                retryPolicy: new ProviderRegistryRetryPolicy(delayAsync: _ => throw new Exception("must not retry")));
            Assert.Equal(ProviderRegistrySnapshotState.InvalidRequest,
                (await discovery.GetProviderEndPointsAsync("com.foo.Service")).State);
            Assert.Equal(1, backend.ChildrenReads);
        }

        [Theory]
        [InlineData("tri://127.0.0.1/com.foo.Service", true)]
        [InlineData("tri://127.0.0.1/com.foo.Service", false)]
        [InlineData("dubbo://127.0.0.1:0/com.foo.Service", true)]
        [InlineData("dubbo://127.0.0.1:0/com.foo.Service", false)]
        public async Task ZooKeeperDiscovery_InvalidProviderPortsDoNotPoisonTheSnapshot(
            string invalidProvider, bool hasValidProvider)
        {
            var zooKeeper = new FakeProviderZooKeeper();
            zooKeeper.Children!.Add(Uri.EscapeDataString(invalidProvider));
            if (hasValidProvider)
                zooKeeper.Children.Add(Uri.EscapeDataString("tri://127.0.0.1:20880/com.foo.Service"));
            zooKeeper.Nodes["/apps/com.foo.Service/providers"] = NodeWithChildren(zooKeeper.Children.Count);
            using var discovery = ProviderDiscovery.ForZooKeeper(zooKeeper, "/apps/",
                new DubboClientZookeeperWatcher(null!), () => { },
                retryPolicy: new ProviderRegistryRetryPolicy(delayAsync: _ => Task.CompletedTask));

            ProviderRegistrySnapshot result = await discovery.GetProviderEndPointsAsync("com.foo.Service");

            Assert.Equal(hasValidProvider ? ProviderRegistrySnapshotState.Available
                : ProviderRegistrySnapshotState.Empty, result.State);
            if (hasValidProvider) Assert.Equal(20880, Assert.Single(result.EndPoints).EndPoint.Port);
            else Assert.Empty(result.EndPoints);
            Assert.Equal(1, zooKeeper.ChildrenReads);
        }

        [Fact]
        public async Task ZooKeeperDiscovery_MissingServiceIsEmptyAndWatchedForCreation()
        {
            var zooKeeper = new FakeProviderZooKeeper();
            using var discovery = ProviderDiscovery.ForZooKeeper(zooKeeper, "/apps/",
                new DubboClientZookeeperWatcher(null!), () => { });

            var result = await discovery.GetProviderEndPointsAsync("com.foo.Service");

            Assert.Equal(ProviderRegistrySnapshotState.Empty, result.State);
            Assert.Equal("no provider in [com.foo.Service]", result.ErrorInfo);
            Assert.Equal(new[]
            {
                "/apps/com.foo.Service/providers"
            },
                zooKeeper.ExistingPaths);
            Assert.Equal(new[] { "/apps/com.foo.Service/providers" }, zooKeeper.ExistenceWatchPaths);
            Assert.Equal(0, zooKeeper.ChildrenReads);
        }

        [Fact]
        public async Task ZooKeeperDiscovery_MissingServiceCreationInvalidatesEmptySnapshot()
        {
            const string servicePath = "/apps/com.foo.Service";
            const string providerPath = servicePath + "/providers";
            var zooKeeper = new FakeProviderZooKeeper();
            ProviderDiscovery? discovery = null;
            var refreshed = new TaskCompletionSource<ProviderRegistrySnapshot>(
                TaskCreationOptions.RunContinuationsAsynchronously);
            discovery = ProviderDiscovery.ForZooKeeper(
                zooKeeper,
                "/apps/",
                new DubboClientZookeeperWatcher(null!),
                () => { },
                async serviceName =>
                {
                    ProviderRegistrySnapshot snapshot =
                        await discovery!.GetProviderEndPointsAsync(serviceName);
                    refreshed.TrySetResult(snapshot);
                });
            using (discovery)
            {
                ProviderRegistrySnapshot initial =
                    await discovery.GetProviderEndPointsAsync("com.foo.Service");
                Assert.Equal(ProviderRegistrySnapshotState.Empty, initial.State);

                zooKeeper.Nodes[servicePath] = NodeWithChildren(1);
                zooKeeper.Nodes[providerPath] = NodeWithChildren(1);
                zooKeeper.Children!.Add(Uri.EscapeDataString(
                    "dubbo://127.0.0.1:20880/com.foo.Service?application=demo"));
                await Assert.IsAssignableFrom<IProviderChangeWatch>(zooKeeper.ExistenceWatcher)
                    .NotifyChangedAsync(providerPath);

                ProviderRegistrySnapshot current =
                    await refreshed.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(ProviderRegistrySnapshotState.Available, current.State);
                Assert.Single(current.EndPoints);
            }
        }

        [Fact]
        public async Task ZooKeeperDiscovery_EmptyProvidersReportsNoEndpoint()
        {
            var zooKeeper = new FakeProviderZooKeeper();
            zooKeeper.Nodes["/apps/com.foo.Service/providers"] = NodeWithChildren(0);
            using var discovery = ProviderDiscovery.ForZooKeeper(zooKeeper, "/apps/",
                new DubboClientZookeeperWatcher(null!), () => { });

            var result = await discovery.GetProviderEndPointsAsync("com.foo.Service");

            Assert.Equal(ProviderRegistrySnapshotState.Empty, result.State);
            Assert.Equal("no provider endpoint in [com.foo.Service]", result.ErrorInfo);
            Assert.Empty(result.EndPoints);
            Assert.Equal(1, zooKeeper.ChildrenReads);
            Assert.IsAssignableFrom<IProviderChangeWatch>(zooKeeper.ReceivedWatcher);
        }

        [Fact]
        public async Task ZooKeeperDiscovery_RetriesUnavailableSnapshotsWithoutPerRequestRetries()
        {
            const string providerPath = "/apps/com.foo.Service/providers";
            var zooKeeper = new FakeProviderZooKeeper();
            zooKeeper.Nodes[providerPath] = NodeWithChildren(1);
            zooKeeper.ChildrenReader = _ =>
                Task.FromResult<IReadOnlyList<string>>(null!);
            var retryPolicy = new ProviderRegistryRetryPolicy(
                maxAttempts: 3,
                delayAsync: _ => Task.CompletedTask);
            using var discovery = ProviderDiscovery.ForZooKeeper(
                zooKeeper,
                "/apps/",
                new DubboClientZookeeperWatcher(null!),
                () => { },
                retryPolicy: retryPolicy);

            ProviderRegistrySnapshot result =
                await discovery.GetProviderEndPointsAsync("com.foo.Service");

            Assert.Equal(ProviderRegistrySnapshotState.Unavailable, result.State);
            // Three snapshot attempts plus one best-effort watch repair per failure.
            Assert.Equal(6, zooKeeper.ChildrenReads);
            // Each initial/repair read watches existence and confirms a null children result.
            Assert.Equal(12, zooKeeper.ExistenceWatchPaths.Count);
            Assert.NotEmpty(zooKeeper.ExistsRetryTimes);
            Assert.All(zooKeeper.ExistsRetryTimes, retryTime => Assert.Equal(0, retryTime));
            Assert.All(zooKeeper.ChildrenRetryTimes, retryTime => Assert.Equal(0, retryTime));
        }

        [Fact]
        public async Task ZooKeeperDiscovery_ExistingProvidersPassesWatcherAndSignalsRecovery()
        {
            var zooKeeper = new FakeProviderZooKeeper();
            zooKeeper.Nodes["/apps/com.foo.Service/providers"] = NodeWithChildren(1);
            zooKeeper.Children!.Add(Uri.EscapeDataString(
                "dubbo://127.0.0.1:20880/com.foo.Service?application=demo"));
            var watcher = new DubboClientZookeeperWatcher(null!);
            int recoveries = 0;
            using var discovery = ProviderDiscovery.ForZooKeeper(zooKeeper, "/apps/", watcher,
                () => recoveries++);

            var result = await discovery.GetProviderEndPointsAsync("com.foo.Service");

            Assert.Equal(ProviderRegistrySnapshotState.Available, result.State);
            Assert.Null(result.ErrorInfo);
            Assert.Single(result.EndPoints);
            Assert.Equal("127.0.0.1:20880", result.EndPoints[0].EndPoint.ToString());
            Assert.IsAssignableFrom<IProviderChangeWatch>(zooKeeper.ReceivedWatcher);
            Assert.Equal(1, zooKeeper.ChildrenReads);
            Assert.NotEmpty(zooKeeper.ExistsRetryTimes);
            Assert.All(zooKeeper.ExistsRetryTimes, retryTime => Assert.Equal(0, retryTime));
            Assert.All(zooKeeper.ChildrenRetryTimes, retryTime => Assert.Equal(0, retryTime));
            Assert.Equal(1, recoveries);
        }

        [Fact]
        public async Task ZooKeeperDiscovery_ChangeInvalidatesSnapshotAndTriggersFullReread()
        {
            var zooKeeper = new FakeProviderZooKeeper();
            zooKeeper.Nodes["/apps/com.foo.Service/providers"] = NodeWithChildren(1);
            zooKeeper.Children!.Add(Uri.EscapeDataString(
                "dubbo://127.0.0.1:20880/com.foo.Service?application=demo"));
            ProviderDiscovery? discovery = null;
            int changeNotifications = 0;
            var refreshed = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously);
            discovery = ProviderDiscovery.ForZooKeeper(
                zooKeeper,
                "/apps/",
                new DubboClientZookeeperWatcher(null!),
                () => { },
                async serviceName =>
                {
                    Assert.Equal("com.foo.Service", serviceName);
                    changeNotifications++;
                    zooKeeper.Children!.Add(Uri.EscapeDataString(
                        "tri://127.0.0.2:50051/com.foo.Service?application=demo"));
                    ProviderRegistrySnapshot updated =
                        await discovery!.GetProviderEndPointsAsync(serviceName);
                    Assert.Equal(2, updated.EndPoints.Count);
                    refreshed.TrySetResult();
                });
            using (discovery)
            {
                ProviderRegistrySnapshot initial =
                    await discovery.GetProviderEndPointsAsync("com.foo.Service");
                Assert.Single(initial.EndPoints);

                await Assert.IsAssignableFrom<IProviderChangeWatch>(zooKeeper.ReceivedWatcher)
                    .NotifyChangedAsync("/apps/com.foo.Service/providers");
                await refreshed.Task.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Equal(1, changeNotifications);
                Assert.Equal(2, zooKeeper.ChildrenReads);
            }
        }

        [Fact]
        public async Task ZooKeeperDiscovery_RemovedPreviouslyWatchedProviderPathIsConfirmedEmpty()
        {
            var zooKeeper = new FakeProviderZooKeeper();
            const string providerPath = "/apps/com.foo.Service/providers";
            zooKeeper.Nodes["/apps/com.foo.Service"] = NodeWithChildren(1);
            zooKeeper.Nodes[providerPath] = NodeWithChildren(1);
            zooKeeper.Children!.Add(Uri.EscapeDataString(
                "dubbo://127.0.0.1:20880/com.foo.Service?application=demo"));
            using var discovery = ProviderDiscovery.ForZooKeeper(
                zooKeeper,
                "/apps/",
                new DubboClientZookeeperWatcher(null!),
                () => { });

            ProviderRegistrySnapshot available =
                await discovery.GetProviderEndPointsAsync("com.foo.Service");
            zooKeeper.Nodes.Remove(providerPath);

            ProviderRegistrySnapshot removed =
                await discovery.GetProviderEndPointsAsync("com.foo.Service");

            Assert.Equal(ProviderRegistrySnapshotState.Available, available.State);
            Assert.Single(available.EndPoints);
            Assert.Equal(ProviderRegistrySnapshotState.Empty, removed.State);
            Assert.Empty(removed.EndPoints);
        }


        [Fact]
        public async Task ZooKeeperDiscovery_WatchesProviderNodeUntilItIsRecreated()
        {
            var zooKeeper = new FakeProviderZooKeeper();
            const string servicePath = "/apps/com.foo.Service";
            const string providerPath = servicePath + "/providers";
            zooKeeper.Nodes[servicePath] = NodeWithChildren(1);
            zooKeeper.Nodes[providerPath] = NodeWithChildren(1);
            zooKeeper.Children!.Add(Uri.EscapeDataString(
                "dubbo://127.0.0.1:20880/com.foo.Service?application=demo"));

            ProviderDiscovery? discovery = null;
            var providerReturned = new TaskCompletionSource<ProviderRegistrySnapshot>(
                TaskCreationOptions.RunContinuationsAsynchronously);
            discovery = ProviderDiscovery.ForZooKeeper(
                zooKeeper,
                "/apps/",
                new DubboClientZookeeperWatcher(null!),
                () => { },
                async serviceName =>
                {
                    ProviderRegistrySnapshot refreshed =
                        await discovery!.GetProviderEndPointsAsync(serviceName);
                    if (refreshed.State == ProviderRegistrySnapshotState.Available)
                        providerReturned.TrySetResult(refreshed);
                });
            using (discovery)
            {
                Assert.Single((await discovery.GetProviderEndPointsAsync("com.foo.Service")).EndPoints);

                zooKeeper.Nodes.Remove(providerPath);
                zooKeeper.Children.Clear();
                ProviderRegistrySnapshot empty =
                    await discovery.GetProviderEndPointsAsync("com.foo.Service");
                Assert.Equal(ProviderRegistrySnapshotState.Empty, empty.State);
                Assert.Equal(providerPath, zooKeeper.LastChildrenPath);

                zooKeeper.Nodes[providerPath] = NodeWithChildren(1);
                zooKeeper.Children.Add(Uri.EscapeDataString(
                    "tri://127.0.0.2:50051/com.foo.Service?application=demo"));
                await Assert.IsAssignableFrom<IProviderChangeWatch>(zooKeeper.ReceivedWatcher)
                    .NotifyChangedAsync(providerPath);

                ProviderRegistrySnapshot recovered =
                    await providerReturned.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Single(recovered.EndPoints);
                Assert.Equal(50051, recovered.EndPoints[0].EndPoint.Port);
                Assert.Equal(2, zooKeeper.ChildrenReads);
            }
        }

        [Fact]
        public async Task ZooKeeperDiscovery_ChangeDuringLookupForcesFreshSnapshot()
        {
            var zooKeeper = new FakeProviderZooKeeper();
            const string providerPath = "/apps/com.foo.Service/providers";
            zooKeeper.Nodes[providerPath] = NodeWithChildren(0);
            var initialReadStarted = new TaskCompletionSource(
                TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseInitialRead = new TaskCompletionSource<IReadOnlyList<string>>(
                TaskCreationOptions.RunContinuationsAsynchronously);
            int reads = 0;
            zooKeeper.ChildrenReader = async _ =>
            {
                if (Interlocked.Increment(ref reads) == 1)
                {
                    initialReadStarted.TrySetResult();
                    return await releaseInitialRead.Task;
                }
                return zooKeeper.Children!.ToArray();
            };
            zooKeeper.Children!.Clear();

            ProviderDiscovery? discovery = null;
            var refreshedSnapshot = new TaskCompletionSource<ProviderRegistrySnapshot>(
                TaskCreationOptions.RunContinuationsAsynchronously);
            discovery = ProviderDiscovery.ForZooKeeper(
                zooKeeper,
                "/apps/",
                new DubboClientZookeeperWatcher(null!),
                () => { },
                async serviceName =>
                {
                    ProviderRegistrySnapshot refreshed =
                        await discovery!.GetProviderEndPointsAsync(serviceName);
                    refreshedSnapshot.TrySetResult(refreshed);
                });
            using (discovery)
            {
                Task<ProviderRegistrySnapshot> initialLookup =
                    discovery.GetProviderEndPointsAsync("com.foo.Service");
                await initialReadStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));

                zooKeeper.Children.Add(Uri.EscapeDataString(
                    "dubbo://127.0.0.1:20880/com.foo.Service?application=demo"));
                await Assert.IsAssignableFrom<IProviderChangeWatch>(zooKeeper.ReceivedWatcher)
                    .NotifyChangedAsync(providerPath);
                releaseInitialRead.TrySetResult(Array.Empty<string>());

                ProviderRegistrySnapshot initial = await initialLookup;
                ProviderRegistrySnapshot refreshed =
                    await refreshedSnapshot.Task.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Equal(ProviderRegistrySnapshotState.Empty, initial.State);
                Assert.Equal(ProviderRegistrySnapshotState.Available, refreshed.State);
                Assert.Single(refreshed.EndPoints);
                Assert.Equal(2, zooKeeper.ChildrenReads);
            }
        }

        [Fact]
        public async Task ZooKeeperDiscovery_ProviderNodeDisappearingDuringReadIsConfirmedEmptyAndRewatched()
        {
            const string providerPath = "/apps/com.foo.Service/providers";
            var zooKeeper = new FakeProviderZooKeeper();
            zooKeeper.ChildrenReader = _ =>
            {
                zooKeeper.Nodes.Remove(providerPath);
                return Task.FromResult<IReadOnlyList<string>>(null!);
            };
            zooKeeper.Nodes[providerPath] = NodeWithChildren(1);
            int recoveries = 0;
            using var discovery = ProviderDiscovery.ForZooKeeper(zooKeeper, "/apps/",
                new DubboClientZookeeperWatcher(null!), () => recoveries++);

            var result = await discovery.GetProviderEndPointsAsync("com.foo.Service");

            Assert.Equal(ProviderRegistrySnapshotState.Empty, result.State);
            Assert.Equal("no provider in [com.foo.Service]", result.ErrorInfo);
            Assert.Empty(result.EndPoints);
            Assert.Equal(1, zooKeeper.ChildrenReads);
            Assert.All(zooKeeper.ExistsRetryTimes, retryTime => Assert.Equal(0, retryTime));
            Assert.All(zooKeeper.ChildrenRetryTimes, retryTime => Assert.Equal(0, retryTime));
            Assert.Equal(1, recoveries);
            Assert.Equal(new[] { providerPath, providerPath }, zooKeeper.ExistenceWatchPaths);
        }

        [Fact]
        public async Task ZooKeeperDiscovery_AccessDeniedIsNotReportedAsTransientUnavailability()
        {
            var zooKeeper = new FakeProviderZooKeeper
            {
                ChildrenReader = _ => Task.FromException<IReadOnlyList<string>>(
                    new KeeperException.NoAuthException())
            };
            zooKeeper.Nodes["/apps/com.foo.Service/providers"] = NodeWithChildren(1);
            using var discovery = ProviderDiscovery.ForZooKeeper(
                zooKeeper,
                "/apps/",
                new DubboClientZookeeperWatcher(null!),
                () => { });

            ProviderRegistrySnapshot result =
                await discovery.GetProviderEndPointsAsync("com.foo.Service");

            Assert.Equal(ProviderRegistrySnapshotState.PermissionDenied, result.State);
            Assert.Empty(result.EndPoints);
            Assert.Contains("NoAuth", result.ErrorInfo);
        }

        [Fact]
        public async Task ZooKeeperDiscovery_AuthenticationFailureIsNotReportedAsTransientUnavailability()
        {
            var zooKeeper = new FakeProviderZooKeeper
            {
                ChildrenReader = _ => Task.FromException<IReadOnlyList<string>>(
                    new KeeperException.AuthFailedException())
            };
            zooKeeper.Nodes["/apps/com.foo.Service/providers"] = NodeWithChildren(1);
            using var discovery = ProviderDiscovery.ForZooKeeper(
                zooKeeper,
                "/apps/",
                new DubboClientZookeeperWatcher(null!),
                () => { });

            ProviderRegistrySnapshot result =
                await discovery.GetProviderEndPointsAsync("com.foo.Service");

            Assert.Equal(ProviderRegistrySnapshotState.PermissionDenied, result.State);
            Assert.Empty(result.EndPoints);
            Assert.Contains("AuthFailed", result.ErrorInfo);
        }

        [Fact]
        public async Task ZooKeeperDiscovery_BadPathArgumentsAreReportedAsInvalidRequest()
        {
            var zooKeeper = new FakeProviderZooKeeper
            {
                ChildrenReader = _ => Task.FromException<IReadOnlyList<string>>(
                    new KeeperException.BadArgumentsException("/apps/com.foo.Service/providers"))
            };
            zooKeeper.Nodes["/apps/com.foo.Service/providers"] = NodeWithChildren(1);
            using var discovery = ProviderDiscovery.ForZooKeeper(
                zooKeeper,
                "/apps/",
                new DubboClientZookeeperWatcher(null!),
                () => { });

            ProviderRegistrySnapshot result =
                await discovery.GetProviderEndPointsAsync("com.foo.Service");

            Assert.Equal(ProviderRegistrySnapshotState.InvalidRequest, result.State);
            Assert.Empty(result.EndPoints);
            Assert.Contains("BadArguments", result.ErrorInfo);
        }

        private static Stat NodeWithChildren(int count) =>
            new Stat(1, 2, 3, 4, 5, 6, 7, 8, 9, count, 11);

        [Fact]
        public void SharedProviderUrlContracts_AreOwnedByProtocol()
        {
            Assert.Equal("DubboNet.DubboService", typeof(ProviderUrlKeys).Namespace);
            Assert.Equal("DubboNet.DubboService", typeof(ProviderProtocolSchemes).Namespace);
            Assert.Equal("interface", ProviderUrlKeys.Interface);
            Assert.Equal("dubbo", ProviderProtocolSchemes.Dubbo);
            Assert.Equal("tri", ProviderProtocolSchemes.Tri);
        }

        [Fact]
        public void RegistryImplementationHasItsOwnNamespace_WithoutMovingPublicClients()
        {
            Assert.Equal("DubboNet.Registry", typeof(ProviderDiscovery).Namespace);
            Assert.Equal("DubboNet.Registry", typeof(RegistryCategories).Namespace);
            Assert.Equal("DubboNet.Registry", typeof(ConsumerRegistrationConfiguration).Namespace);
            Assert.Equal("DubboNet.Clients.RegistryClient", typeof(MyNacos).Namespace);
            Assert.Equal("DubboNet.Clients.RegistryClient", typeof(MyZookeeper).Namespace);
            Assert.Equal("DubboNet.Clients.RegistryClient", typeof(ZNode).Namespace);
        }

        [Fact]
        public void RegistryCategories_AreSharedWithoutIncludingZooKeeperPathSeparators()
        {
            Assert.Equal("providers", RegistryCategories.Providers);
            Assert.Equal("consumers", RegistryCategories.Consumers);
            Assert.Equal("/providers", ZooKeeperRegistryPaths.ProvidersSuffix);
            Assert.Equal("/consumers/", ZooKeeperRegistryPaths.ConsumersDirectory);
        }

        [Theory]
        [InlineData(null, "/dubbo/", "/dubbo")]
        [InlineData("apps", "/apps/", "/apps")]
        [InlineData(" /apps/ ", "/apps/", "/apps")]
        public void RegistryRoots_PreserveExistingZooKeeperNormalization(
            string root, string expectedProviderRoot, string expectedMetadataRoot)
        {
            var config = new DubboClient.DubboClientConf { DubboRootPath = root };

            Assert.Equal((expectedProviderRoot, expectedMetadataRoot),
                DubboClient.ResolveRegistryPaths(false, false, config));
        }

        [Fact]
        public void ConsumerRegistration_PreservesZooKeeperPathAndNacosServiceName()
        {
            var options = new ConsumerRegistrationOptions
            {
                Enabled = true,
                ApplicationName = "orders-consumer",
                Host = "127.0.0.1",
                InstanceId = "test-instance"
            }.Snapshot();
            var registration = new ConsumerRegistration(options, "owner", "/apps/",
                "com.foo.Service", "1", "prod");

            Assert.Equal("/apps/com.foo.Service/consumers/" + Uri.EscapeDataString(registration.ConsumerUrl),
                registration.ZooKeeperPath);
            Assert.Equal("consumers:com.foo.Service:1:prod", registration.NacosServiceName);
            Assert.Equal("consumers", registration.Metadata["category"]);
        }
    }
}
