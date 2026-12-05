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
using DubboNet.Metadata;
using DubboNet.Registry;

namespace UnitTestForDubboNet;

public partial class BinaryTripleHttp2Test
{
    [Fact]
    public async Task SlowDriverApplicationDoesNotBlockAnotherServicesCancellationCleanup()
    {
        await using var server = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(server.Port);
        await AssertSuccessfulCallAsync(fixture.Client);
        using var application = fixture.BeginApplication("demo.Service");
        ProviderRegistrySnapshot snapshot = await fixture.DiscoverAsync("demo.Service");
        RegistryRead pending = fixture.Registry.PauseNextRead();
        using var cancellation = new CancellationTokenSource();
        var other = new DubboInvocation("other.Service", "echo",
            new[] { "java.lang.String" }, new object[] { "hello" });
        var query = fixture.Client.QueryAsync(other, cancellation.Token);
        await pending.Started.Task.WaitAsync(TimeSpan.FromSeconds(5));

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Task blocker = Task.Run(() =>
        {
            // AddDubboServiceDriver synchronizes on its instance. Hold that slow dependency
            // while another operation must release its application state through the global map.
            lock (fixture.Drivers)
            {
                entered.SetResult();
                release.Task.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
            }
        });
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Task<bool> apply = Task.Run(() => application.Apply(snapshot));
        try
        {
            Assert.True(SpinWait.SpinUntil(() =>
            {
                if (!Monitor.TryEnter(application.State)) return true;
                Monitor.Exit(application.State);
                return false;
            }, TimeSpan.FromSeconds(5)), "Snapshot application did not reach its per-service gate.");
            cancellation.Cancel();
            var result = await query.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.False(result.QuerySuccess);
            Assert.Contains("canceled by caller", result.ErrorMeaasge);
            Assert.Equal(1, fixture.SnapshotApplications.Count);
        }
        finally
        {
            release.TrySetResult();
            pending.Complete();
            await Task.WhenAll(blocker, apply).WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task RecoveryRefreshesOtherServicesAfterOneReadThrows()
    {
        using var fixture = new RegistryRecoveryClient(12345);
        await fixture.Client.ReflushProviderAsync("first.Service");
        await fixture.Client.ReflushProviderAsync("second.Service");
        int reads = 0;
        fixture.Registry.ReadFailure = _ => Interlocked.Increment(ref reads) == 1
            ? new InvalidOperationException("one service failed") : null;
        fixture.Registry.SetFailure(ProviderRegistrySnapshotState.Empty);

        await fixture.Client.ReLoadDubboDriverCollection().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(3, reads); // The first adapter exception consumes one retry before the next service.
        Assert.Empty(fixture.SnapshotApplications);
        await fixture.Client.ReLoadDubboDriverCollection().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(5, reads);
    }

    [Fact]
    public async Task ProviderNotificationsRefreshCachedMetadataEvenWhenDriverIsUnchanged()
    {
        await using var first = await Server.StartAsync();
        await using var second = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(first.Port);
        const string publication = "&application=demo-provider&release=3.3.0";
        fixture.Registry.SetProvider(first.Port, publication);
        int metadataReads = 0;
        fixture.SetMetadataExists(_ =>
        {
            metadataReads++;
            return Task.FromResult(false);
        });
        fixture.SetTelnetLoader((service, _) => Task.FromResult(DubboTelnetMetadataResult.Success(new[]
        {
            new DubboMethodMetadata { ServiceName = service, Name = "echo", ReturnType = "java.lang.String",
                ParameterTypes = new[] { "java.lang.String" } }
        })));
        await AssertSuccessfulCallAsync(fixture.Client);
        Assert.Single(await fixture.Client.GetServiceMethodsMetadataAsync("demo.Service"));
        int before = metadataReads;
        Assert.True(before > 0);

        await fixture.Registry.NotifyAsync();
        await fixture.WaitForRefreshAsync();
        Assert.True(metadataReads > before);
        before = metadataReads;

        fixture.Registry.SetProvider(first.Port, publication + "&revision=updated");
        await fixture.Registry.NotifyAsync();
        await fixture.WaitForRefreshAsync();
        Assert.True(metadataReads > before); // metadata-relevant changes at the same address still refresh
        before = metadataReads;

        fixture.Registry.SetProvider(second.Port, publication);
        await fixture.Registry.NotifyAsync();
        await fixture.WaitForRefreshAsync();
        Assert.True(metadataReads > before);
        await AssertSuccessfulCallAsync(fixture.Client);
        Assert.Single(first.Bodies);
        Assert.Single(second.Bodies);

        fixture.Registry.SetFailure(ProviderRegistrySnapshotState.Empty);
        await fixture.Registry.NotifyAsync();
        await fixture.WaitForRefreshAsync();
        await Assert.ThrowsAsync<DubboMetadataException>(() =>
            fixture.Client.GetServiceMethodsMetadataAsync("demo.Service"));
    }
}
