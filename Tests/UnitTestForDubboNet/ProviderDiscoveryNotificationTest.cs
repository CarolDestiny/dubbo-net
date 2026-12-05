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
using DubboNet.Registry;

namespace UnitTestForDubboNet;

public sealed class ProviderDiscoveryNotificationTest
{
    private const string Service = "demo.Service";

    [Fact]
    public async Task SynchronousNotificationDuringSubscriptionRefreshesAfterInitialRead()
    {
        var adapter = new NotificationAdapter { NotifyOnFirstRead = true };
        var refreshed = new TaskCompletionSource<ProviderRegistrySnapshot>(TaskCreationOptions.RunContinuationsAsynchronously);
        ProviderDiscovery? discovery = null;
        using (discovery = ProviderDiscovery.ForAdapter(adapter,
            async service => refreshed.TrySetResult(await discovery!.GetProviderEndPointsAsync(service))))
        {
            ProviderRegistrySnapshot first = await discovery.GetProviderEndPointsAsync(Service);
            Assert.Equal("first", first.ErrorInfo);
            Assert.Equal("current", (await refreshed.Task.WaitAsync(TimeSpan.FromSeconds(5))).ErrorInfo);
            Assert.Equal(2, adapter.Reads);
        }
    }

    [Fact]
    public async Task NotificationStillRefreshesWhenTheOverlappingReadFaults()
    {
        var adapter = new NotificationAdapter { PauseFirstRead = true };
        var refreshed = new TaskCompletionSource<ProviderRegistrySnapshot>(TaskCreationOptions.RunContinuationsAsynchronously);
        ProviderDiscovery? discovery = null;
        using (discovery = ProviderDiscovery.ForAdapter(adapter,
            async service => refreshed.TrySetResult(await discovery!.GetProviderEndPointsAsync(service))))
        {
            Task<ProviderRegistrySnapshot> first = discovery.GetProviderEndPointsAsync(Service);
            await adapter.NotifyAsync();
            adapter.Pending.TrySetException(new IOException("first read failed"));
            ProviderRegistrySnapshot retried = await first;
            Assert.Equal(ProviderRegistrySnapshotState.Empty, retried.State);
            Assert.Equal("current", retried.ErrorInfo);
            Assert.Equal("current", (await refreshed.Task.WaitAsync(TimeSpan.FromSeconds(5))).ErrorInfo);
            Assert.Equal(3, adapter.Reads); // The faulted read is retried after the overlapping notification.
        }
    }

    private static ProviderRegistrySnapshot Snapshot(string label) => new(Service,
        Array.Empty<DubboServiceEndPointInfo>(), ProviderRegistrySnapshotState.Empty, label);

    private sealed class NotificationAdapter : IProviderRegistryAdapter
    {
        private Func<ProviderRegistryChange, Task> _onChanged = null!;
        internal bool NotifyOnFirstRead { get; init; }
        internal bool PauseFirstRead { get; init; }
        internal int Reads { get; private set; }
        internal TaskCompletionSource<ProviderRegistrySnapshot> Pending { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<ProviderRegistrySnapshot> GetSnapshotAsync(string service,
            Func<ProviderRegistryChange, Task> onChanged)
        {
            _onChanged = onChanged;
            if (++Reads == 1)
            {
                if (NotifyOnFirstRead)
                    onChanged(new ProviderRegistryChange(service)).GetAwaiter().GetResult();
                return PauseFirstRead ? Pending.Task : Task.FromResult(Snapshot("first"));
            }
            return Task.FromResult(Snapshot("current"));
        }

        internal Task NotifyAsync() => _onChanged(new ProviderRegistryChange(Service));
        public void Dispose() { }
    }
}
