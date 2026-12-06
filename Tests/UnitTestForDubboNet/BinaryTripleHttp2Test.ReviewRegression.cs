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
using DubboNet.DubboService.DataModle;
using DubboNet.Metadata;
using DubboNet.Registry;

namespace UnitTestForDubboNet;

public partial class BinaryTripleHttp2Test
{
    [Fact]
    public async Task DiscoveryRechecksOverloadsBeforeSendingHttpJson()
    {
        await using var server = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(server.Port, TripleWireMode.HttpJson);
        fixture.Registry.SetFailure(ProviderRegistrySnapshotState.Empty);
        fixture.Registry.ReadFailure = _ =>
        {
            if (fixture.Registry.Reads == 2) fixture.Registry.SetProvider(server.Port);
            return null;
        };
        fixture.SetMetadataExists(_ => Task.FromResult(false));
        fixture.SetTelnetLoader((service, _) => Task.FromResult(DubboTelnetMetadataResult.Success(
            new[] { "java.lang.String", "java.lang.Long" }.Select(type => new DubboMethodMetadata
            {
                ServiceName = service, Name = "echo", ReturnType = "java.lang.String",
                ParameterTypes = new[] { type }
            }).ToArray())));

        var result = await fixture.Client.QueryAsync(BinaryTripleTransportTest.Invocation)
            .WaitAsync(TimeSpan.FromSeconds(5));

        Assert.False(result.QuerySuccess);
        Assert.Contains("overloaded method", result.ErrorMeaasge);
        Assert.Empty(server.Bodies);
    }

    [Fact]
    public async Task NotificationRefreshesMetadataAfterBusinessDiscoveryAlreadyInstalledReplacement()
    {
        await using var first = await Server.StartAsync();
        await using var second = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(first.Port);
        fixture.Registry.SetProvider(first.Port, "&application=first&release=3.3.0");
        fixture.SetMetadataCenterLoader(path => System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
        {
            canonicalName = "demo.Service",
            methods = new[] { new { name = "echo", returnType = "java.lang.String",
                parameterTypes = new[] { path.EndsWith("/first", StringComparison.Ordinal) ? "java.lang.String" : "java.lang.Long" } } }
        }));
        Assert.Equal("java.lang.String", Assert.Single(await fixture.Client.GetServiceMethodsMetadataAsync("demo.Service")).ParameterTypes[0]);
        Assert.False(fixture.Client.HasServiceDriver("demo.Service"));
        fixture.Registry.SetProvider(second.Port, "&application=second&release=3.3.0");
        await AssertSuccessfulCallAsync(fixture.Client);

        await fixture.Registry.NotifyAsync();
        await fixture.WaitForRefreshAsync();

        Assert.Equal("java.lang.Long", Assert.Single(await fixture.Client.GetServiceMethodsMetadataAsync("demo.Service")).ParameterTypes[0]);
    }

    [Fact]
    public async Task SupersededNotificationStillRefreshesMetadataForInstalledReplacement()
    {
        await using var first = await Server.StartAsync();
        await using var second = await Server.StartAsync();
        int notificationRead = -1;
        int superseded = 0;
        // Finish the business call after the notification read completes and before
        // the notification can apply that snapshot.
        using var fixture = new RegistryRecoveryClient(first.Port,
            onLookupCompletedAsync: current =>
            {
                if (current.Registry.Reads == notificationRead && Interlocked.Exchange(ref superseded, 1) == 0)
                    return AssertSuccessfulCallAsync(current.Client);
                return Task.CompletedTask;
            });
        fixture.Registry.SetProvider(first.Port, "&application=first&release=3.3.0");
        fixture.SetMetadataCenterLoader(path => System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(new
        {
            canonicalName = "demo.Service",
            methods = new[] { new { name = "echo", returnType = "java.lang.String",
                parameterTypes = new[] { path.EndsWith("/first", StringComparison.Ordinal) ? "java.lang.String" : "java.lang.Long" } } }
        }));
        // A retained driver can still be empty when a metadata-only read recovers.
        fixture.Drivers.AddDubboServiceDriver("demo.Service", new List<DubboServiceEndPointInfo>());
        Assert.Equal("java.lang.String", Assert.Single(await fixture.Client.GetServiceMethodsMetadataAsync("demo.Service")).ParameterTypes[0]);
        fixture.Registry.SetProvider(second.Port, "&application=second&release=3.3.0");
        notificationRead = fixture.Registry.Reads + 1;
        await fixture.Registry.NotifyAsync().WaitAsync(TimeSpan.FromSeconds(10));
        await fixture.WaitForRefreshAsync();
        Assert.Single(second.Bodies);
        Assert.Equal("java.lang.Long", Assert.Single(await fixture.Client.GetServiceMethodsMetadataAsync("demo.Service")).ParameterTypes[0]);
    }

    [Fact]
    public async Task SupersededDiscoveryRechecksProtocolBeforeSelectingNewerDriver()
    {
        await using var server = await Server.StartAsync();
        int superseded = 0;
        using var fixture = new RegistryRecoveryClient(server.Port, TripleWireMode.HttpJson,
            onLookupCompletedAsync: current =>
            {
                if (current.Registry.Reads == 2 && Interlocked.Exchange(ref superseded, 1) == 0)
                    return current.Client.ReflushProviderAsync("demo.Service");
                return Task.CompletedTask;
            });
        fixture.Registry.SetFailure(ProviderRegistrySnapshotState.Empty);
        fixture.Registry.ReadFailure = _ =>
        {
            if (fixture.Registry.Reads == 2) fixture.Registry.SetProvider(server.Port);
            return null;
        };
        fixture.SetMetadataExists(_ => Task.FromResult(false));
        fixture.SetTelnetLoader((service, _) => Task.FromResult(DubboTelnetMetadataResult.Success(
            new[] { "java.lang.String", "java.lang.Long" }.Select(type => new DubboMethodMetadata
            {
                ServiceName = service, Name = "echo", ReturnType = "java.lang.String",
                ParameterTypes = new[] { type }
            }).ToArray())));

        var result = await fixture.Client.QueryAsync(BinaryTripleTransportTest.Invocation)
            .WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(result.QuerySuccess);
        Assert.Contains("overloaded method", result.ErrorMeaasge);
        Assert.Empty(server.Bodies);
    }

    [Theory]
    [InlineData((int)ProviderRegistrySnapshotState.Unavailable)]
    [InlineData((int)ProviderRegistrySnapshotState.PermissionDenied)]
    [InlineData((int)ProviderRegistrySnapshotState.InvalidRequest)]
    public async Task FailedRefreshCannotSupersedeAnUnappliedUsableSnapshot(int state)
    {
        await using var server = await Server.StartAsync();
        using var fixture = new RegistryRecoveryClient(server.Port);
        using var application = fixture.BeginApplication("demo.Service");
        var success = await fixture.DiscoverAsync("demo.Service");
        fixture.Registry.SetFailure((ProviderRegistrySnapshotState)state);
        await fixture.Client.ReflushProviderAsync("demo.Service");

        Assert.True(application.Apply(success));
        await AssertSuccessfulCallAsync(fixture.Client);
    }
}
