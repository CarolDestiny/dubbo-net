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

using DubboNet.Clients.RegistryClient;
using DubboNet.Registry;
using DubboNet.Testing;
using org.apache.zookeeper;
using System.Threading.Channels;
using Xunit;

namespace DubboNetEndToEndTests;

[Collection(EndToEndTestCollection.Name)]
public sealed class ZooKeeperProviderDiscoveryEndToEndTests
{
    [EndToEndTheory]
    [InlineData("3.3.6", 20880)]
    public async Task Production_reader_discovers_published_provider_from_real_zookeeper(
        string version, int providerPort)
    {
        await using var zookeeper = new MyZookeeper(
            EndToEndTestCatalog.GetRegistryAddress(EndToEndTestCatalog.ZooKeeper));
        using var discovery = new ProviderDiscovery(zookeeper, null!, EndToEndRegistryLayout.RootPath(version) + "/",
            new PassiveWatcher(), _ => Task.CompletedTask, () => { });

        var result = await discovery.GetProviderEndPointsAsync(EndToEndTestCatalog.EchoService);

        Assert.Equal(ProviderRegistrySnapshotState.Available, result.State);
        Assert.Contains(result.EndPoints, endpoint =>
            endpoint.Scheme == "dubbo"
            && endpoint.EndPoint.Port == providerPort
            && endpoint.Interface == EndToEndTestCatalog.EchoService
            && endpoint.Version == "1.0.0"
            && endpoint.Group == $"dubbonet-{version}");
    }

    [EndToEndTheory]
    [InlineData(20880, 20881)]
    public async Task Real_watches_follow_missing_service_creation_empty_providers_and_recreation(
        int initialPort, int replacementPort)
    {
        const string service = "com.example.RegistryRecovery";
        string root = "/dubbonet-discovery-" + Guid.NewGuid().ToString("N");
        string servicePath = root + "/" + service;
        string providersPath = servicePath + "/providers";
        await using var zookeeper = new MyZookeeper(
            EndToEndTestCatalog.GetRegistryAddress(EndToEndTestCatalog.ZooKeeper));
        // Providers mutate the registry through a separate session from the consumer.
        await using var publisher = new MyZookeeper(
            EndToEndTestCatalog.GetRegistryAddress(EndToEndTestCatalog.ZooKeeper));
        Assert.True(await publisher.ConnectZooKeeperAsync());
        ZooKeeper writer = publisher.zooKeeper;
        var createdPaths = new List<string>();
        int generation = 0;
        var changes = Channel.CreateUnbounded<(int Generation, ProviderRegistrySnapshot Snapshot)>();

        async Task CreateAsync(string path)
        {
            await writer.createAsync(path, Array.Empty<byte>(), ZooDefs.Ids.OPEN_ACL_UNSAFE,
                CreateMode.PERSISTENT);
            createdPaths.Add(path);
        }

        string ProviderPath(int port) => providersPath + "/" + Uri.EscapeDataString(
            $"dubbo://127.0.0.1:{port}/{service}?application=registry-recovery");

        try
        {
            await CreateAsync(root);
            ProviderDiscovery? discovery = null;
            discovery = new ProviderDiscovery(zookeeper, null!, root + "/", new PassiveWatcher(),
                async name =>
                {
                    try
                    {
                        int startedInGeneration = Volatile.Read(ref generation);
                        var snapshot = await discovery!.GetProviderEndPointsAsync(name);
                        changes.Writer.TryWrite((startedInGeneration, snapshot));
                    }
                    catch (Exception error)
                    {
                        changes.Writer.TryComplete(error);
                        throw;
                    }
                }, () => { });
            using (discovery)
            {
                Assert.Equal(ProviderRegistrySnapshotState.Empty,
                    (await discovery.GetProviderEndPointsAsync(service)).State);
                await CreateAsync(servicePath);
                await CreateAsync(providersPath);
                await CreateAsync(ProviderPath(initialPort));
                ProviderRegistrySnapshot initial = await NextSnapshotAsync(changes.Reader,
                    ProviderRegistrySnapshotState.Available);
                Assert.Equal(initialPort, Assert.Single(initial.EndPoints).EndPoint.Port);

                int emptyGeneration = Interlocked.Increment(ref generation);
                await writer.deleteAsync(ProviderPath(initialPort));
                ProviderRegistrySnapshot empty = await NextSnapshotAsync(changes.Reader,
                    ProviderRegistrySnapshotState.Empty, minimumGeneration: emptyGeneration);
                Assert.Empty(empty.EndPoints);

                int deletionGeneration = Interlocked.Increment(ref generation);
                await writer.deleteAsync(providersPath);
                // A queued Empty from deleting the last provider is not evidence
                // that deletion of the providers directory was observed.
                await NextSnapshotAsync(changes.Reader, ProviderRegistrySnapshotState.Empty,
                    snapshot => snapshot.ErrorInfo == $"no provider in [{service}]",
                    minimumGeneration: deletionGeneration);
                await writer.deleteAsync(servicePath);
                await CreateAsync(servicePath);
                await CreateAsync(providersPath);
                await CreateAsync(ProviderPath(replacementPort));
                ProviderRegistrySnapshot restored = await NextSnapshotAsync(changes.Reader,
                    ProviderRegistrySnapshotState.Available);
                Assert.Equal(replacementPort, Assert.Single(restored.EndPoints).EndPoint.Port);
            }
        }
        finally
        {
            // This test owns only its unique subtree; never modify provider fixtures.
            foreach (string path in createdPaths.AsEnumerable().Reverse().Distinct())
            {
                try { await writer.deleteAsync(path); }
                catch (KeeperException.NoNodeException) { }
            }
        }
    }

    [Fact]
    public async Task DirectoryDeletionAssertionIgnoresAnEarlierEmptyProviderList()
    {
        const string service = "demo.Service";
        var changes = Channel.CreateUnbounded<(int Generation, ProviderRegistrySnapshot Snapshot)>();
        var earlier = new ProviderRegistrySnapshot(service,
            Array.Empty<DubboNet.Clients.DataModle.DubboServiceEndPointInfo>(),
            ProviderRegistrySnapshotState.Empty, $"no provider endpoint in [{service}]");
        var deletion = new ProviderRegistrySnapshot(service,
            Array.Empty<DubboNet.Clients.DataModle.DubboServiceEndPointInfo>(),
            ProviderRegistrySnapshotState.Empty, $"no provider in [{service}]");
        changes.Writer.TryWrite((0, deletion)); // delayed callback from an earlier missing-directory phase
        changes.Writer.TryWrite((1, earlier)); // current phase, but only the provider list was empty
        changes.Writer.TryWrite((1, deletion));

        Assert.Same(deletion, await NextSnapshotAsync(changes.Reader, ProviderRegistrySnapshotState.Empty,
            snapshot => snapshot.ErrorInfo == $"no provider in [{service}]", minimumGeneration: 1));
        Assert.False(changes.Reader.TryRead(out _));
    }

    private static async Task<ProviderRegistrySnapshot> NextSnapshotAsync(
        ChannelReader<(int Generation, ProviderRegistrySnapshot Snapshot)> changes, ProviderRegistrySnapshotState state,
        Func<ProviderRegistrySnapshot, bool>? matches = null, int minimumGeneration = 0)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        while (true)
        {
            var change = await changes.ReadAsync(timeout.Token);
            if (change.Generation < minimumGeneration) continue;
            ProviderRegistrySnapshot snapshot = change.Snapshot;
            if (snapshot.State == state && (matches == null || matches(snapshot))) return snapshot;
            Assert.True(snapshot.IsUsable, snapshot.ErrorInfo);
        }
    }

    private sealed class PassiveWatcher : Watcher
    {
        public override Task process(WatchedEvent @event) => Task.CompletedTask;
    }
}
