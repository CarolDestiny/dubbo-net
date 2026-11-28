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
using org.apache.zookeeper;
using Xunit;

namespace UnitTestForDubboNet;

public sealed class ProviderDiscoveryZooKeeperRetryBudgetTest
{
    private sealed class PassiveWatcher : Watcher
    {
        public override Task process(WatchedEvent @event) => Task.CompletedTask;
    }

    [Fact]
    public async Task ProductionReader_UsesSingleZooKeeperAttemptAndSnapshotBackoffOnly()
    {
        await using var zookeeper = new MyZookeeper("127.0.0.1:1", sessionTimeOut: 100);
        var scheduledBackoffs = new List<TimeSpan>();
        var retryPolicy = new ProviderRegistryRetryPolicy(
            maxAttempts: 3,
            baseDelay: TimeSpan.FromMilliseconds(10),
            maxDelay: TimeSpan.FromMilliseconds(20),
            delayAsync: delay =>
            {
                scheduledBackoffs.Add(delay);
                return Task.CompletedTask;
            },
            nextJitter: () => 0.5);
        using var discovery = new ProviderDiscovery(
            zookeeper,
            null!,
            "/apps/",
            new PassiveWatcher(),
            _ => Task.CompletedTask,
            () => { },
            retryPolicy);

        ProviderRegistrySnapshot result =
            await discovery.GetProviderEndPointsAsync("com.foo.Service");

        Assert.Equal(ProviderRegistrySnapshotState.Unavailable, result.State);
        Assert.Contains("failed after 1 attempt(s)", result.ErrorInfo);
        Assert.Equal(
            new[] { TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(20) },
            scheduledBackoffs);
    }
}
