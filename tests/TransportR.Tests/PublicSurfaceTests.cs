using System.Reflection;
using System.Text.Json;
using TransportR.Client;
using TransportR.Hub;
using TransportR.Protocol;
using TransportR.Serialization.Arrow;
using TransportR.Serialization.Json;
using TransportR.Serialization.MessagePack;
using TransportR.Storage.Redis;

namespace TransportR.Tests;

public class PublicSurfaceTests
{
    private static readonly Assembly[] RuntimeAssemblies =
    [
        typeof(WireRoutes).Assembly,
        typeof(IDataClient).Assembly,
        typeof(DataHubBuilder).Assembly,
        typeof(RedisStateStore).Assembly,
        typeof(ArrowBatchSerializer).Assembly,
        typeof(JsonBatchSerializer<>).Assembly,
        typeof(MessagePackBatchSerializer<>).Assembly,
    ];

    private static readonly Type[] ExpectedAbstractHandles =
    [
        typeof(Transfer),
        typeof(Send<>),
        typeof(Receive<>),
        typeof(ByteSend),
        typeof(ByteReceive),
    ];

    [Fact]
    public void TokenRenewalResponse_IsInternal_AndConnectionType_IsPublic()
    {
        Assert.False(typeof(TokenRenewalResponse).IsPublic);
        Assert.True(typeof(ConnectionType).IsPublic);
    }

    [Fact]
    public void AllFinalPublicClassesAndRecords_AreSealed()
    {
        var unsealed = RuntimeAssemblies
            .SelectMany(a => a.GetExportedTypes())
            .Where(t => t.IsClass && !t.IsAbstract)
            .Where(t => !(t.IsGenericTypeDefinition
                ? ExpectedAbstractHandles.Contains(t)
                : ExpectedAbstractHandles.Contains(t)))
            .Where(t => !t.IsSealed)
            .Select(t => t.FullName)
            .OrderBy(n => n, StringComparer.Ordinal)
            .ToList();

        Assert.Empty(unsealed);
    }

    [Fact]
    public void ClientInfo_IsConnected_ReflectsDisconnectedAtUtc_AndIsNotSerialized()
    {
        var connected = new ClientInfo
        {
            ClientId = Guid.NewGuid(),
            Groups = ["receivers"],
            DisconnectedAtUtc = null
        };
        var disconnected = new ClientInfo
        {
            ClientId = Guid.NewGuid(),
            Groups = ["receivers"],
            DisconnectedAtUtc = DateTime.UtcNow
        };

        Assert.True(connected.IsConnected);
        Assert.False(disconnected.IsConnected);

        var json = JsonSerializer.Serialize(connected, ControlPlane.Json);
        Assert.DoesNotContain("\"isConnected\"", json, StringComparison.OrdinalIgnoreCase);

        var roundTripped = JsonSerializer.Deserialize<ClientInfo>(json, ControlPlane.Json)!;
        Assert.True(roundTripped.IsConnected);
    }
}
