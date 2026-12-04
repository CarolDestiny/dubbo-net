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
using DubboNet.Registry;
using System.Reflection;

namespace UnitTestForDubboNet;

public sealed class ProviderDiscoveryConfigurationTest
{
    [Fact]
    public async Task ClientPassesConfiguredRetryBudgetAndBackoffToDiscovery()
    {
        using var client = new DubboClient("127.0.0.1:1", new DubboClient.DubboClientConf
        {
            ProviderDiscoveryMaxAttempts = 2,
            ProviderDiscoveryBaseDelay = TimeSpan.FromMilliseconds(10),
            ProviderDiscoveryMaxDelay = TimeSpan.FromMilliseconds(15),
            ProviderDiscoveryJitterRatio = 0
        });
        object discovery = typeof(DubboClient).GetField("_providerDiscovery",
            BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(client)!;
        var policy = (ProviderRegistryRetryPolicy)typeof(ProviderDiscovery).GetField("_retryPolicy",
            BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(discovery)!;
        var delays = new List<TimeSpan>();
        typeof(ProviderRegistryRetryPolicy).GetField("_delayAsync", BindingFlags.Instance | BindingFlags.NonPublic)!
            .SetValue(policy, (Func<TimeSpan, Task>)(delay => { delays.Add(delay); return Task.CompletedTask; }));
        var adapter = new UnavailableRegistry();
        using (var configured = ProviderDiscovery.ForAdapter(adapter, _ => Task.CompletedTask, policy))
            Assert.Equal(ProviderRegistrySnapshotState.Unavailable,
                (await configured.GetProviderEndPointsAsync("demo.Service")).State);
        Assert.Equal(2, adapter.Reads);
        Assert.Equal(new[] { TimeSpan.FromMilliseconds(10) }, delays);
        delays.Clear();
        await policy.DelayBeforeRetryAsync(1);
        await policy.DelayBeforeRetryAsync(2);
        Assert.Equal(new[] { TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(15) }, delays);
    }

    private sealed class UnavailableRegistry : IProviderRegistryAdapter
    {
        internal int Reads { get; private set; }
        public Task<ProviderRegistrySnapshot> GetSnapshotAsync(string service,
            Func<ProviderRegistryChange, Task> onChanged)
        {
            Reads++;
            return Task.FromResult(new ProviderRegistrySnapshot(service,
                Array.Empty<DubboNet.Clients.DataModle.DubboServiceEndPointInfo>(),
                ProviderRegistrySnapshotState.Unavailable));
        }
        public void Dispose() { }
    }

    [Theory]
    [InlineData("attempts")]
    [InlineData("base-delay")]
    [InlineData("max-delay")]
    [InlineData("jitter-negative")]
    [InlineData("jitter-large")]
    [InlineData("jitter-nan")]
    [InlineData("jitter-infinity")]
    public void InvalidRetryConfigurationIsRejectedBeforeConnecting(string invalid)
    {
        var conf = new DubboClient.DubboClientConf();
        switch (invalid)
        {
            case "attempts": conf.ProviderDiscoveryMaxAttempts = 0; break;
            case "base-delay": conf.ProviderDiscoveryBaseDelay = TimeSpan.FromMilliseconds(-1); break;
            case "max-delay": conf.ProviderDiscoveryMaxDelay = TimeSpan.FromMilliseconds(-1); break;
            case "jitter-negative": conf.ProviderDiscoveryJitterRatio = -0.01; break;
            case "jitter-large": conf.ProviderDiscoveryJitterRatio = 1.01; break;
            case "jitter-nan": conf.ProviderDiscoveryJitterRatio = double.NaN; break;
            case "jitter-infinity": conf.ProviderDiscoveryJitterRatio = double.PositiveInfinity; break;
        }
        Assert.Throws<ArgumentOutOfRangeException>(() => new DubboClient("127.0.0.1:1", conf));
    }

    [Theory]
    [InlineData(60, 0)]
    [InlineData(20, 0.5)]
    public void RetryDelayBeyondPortableTimerRangeIsRejected(double days, double jitter)
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new ProviderRegistryRetryPolicy(
            maxAttempts: 2, baseDelay: TimeSpan.FromDays(days), maxDelay: TimeSpan.FromDays(days), jitterRatio: jitter));
    }

    [Theory]
    [InlineData(0.0, 0.0, 100)]
    [InlineData(0.5, 0.0, 50)]
    [InlineData(0.5, 1.0, 150)]
    public async Task ConfiguredJitterRatioChangesTheDelay(double ratio, double random, int expectedMs)
    {
        TimeSpan actual = TimeSpan.Zero;
        var policy = new ProviderRegistryRetryPolicy(baseDelay: TimeSpan.FromMilliseconds(100),
            delayAsync: delay => { actual = delay; return Task.CompletedTask; }, nextJitter: () => random,
            jitterRatio: ratio);
        await policy.DelayBeforeRetryAsync(1);
        Assert.Equal(TimeSpan.FromMilliseconds(expectedMs), actual);
    }
}
