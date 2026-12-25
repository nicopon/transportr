using System.Net;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TransportR.Client.Internal;
using TransportR.Hub;
using TransportR.Hub.Interfaces;
using TransportR.Hub.Services;
using TransportR.Protocol;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// What a client is told when its transfer is refused is the same whichever way the target fails
/// it: a caller allowed to send must not learn, from the words of the answer, which clients exist
/// beyond its reach or in what state. The hub's log keeps the difference.
/// </summary>
public class TargetRefusalTests
{
    private const string OpenGroup = "test";
    private const string ClosedGroup = "closed";

    private sealed class Rules : IFlowControlService
    {
        public bool CanSendTo(IReadOnlySet<string> sourceGroups, IReadOnlySet<string> targetGroups) =>
            !targetGroups.Contains(ClosedGroup);
    }

    [Fact]
    public async Task ATargetThatIsAbsentUnreachableOrOutOfReach_IsRefusedInTheSameWords_AndTheLogSaysWhich()
    {
        var logs = new LogRecorder();
        using var host = TestHubServerFactory.CreateHost(services =>
        {
            services.AddLogging(logging => logging.AddProvider(logs).SetMinimumLevel(LogLevel.Trace));
            services.AddSingleton<IFlowControlService>(new Rules());
        });

        var sourceId = await RegisterAsync(host, [OpenGroup]);
        var targets = new Dictionary<string, Guid>
        {
            ["absent"] = Guid.NewGuid(),
            ["no stream behind the registration"] = await RegisterAsync(host, [OpenGroup]),
            ["not authorized"] = await RegisterAsync(host, [ClosedGroup]),
            ["token expired"] = await RegisterAsync(host, [OpenGroup], DateTime.UtcNow.AddMinutes(-1)),
            ["holds no group"] = await RegisterAsync(host, []),
        };

        var answers = new Dictionary<string, (HttpStatusCode Status, string Body)>();
        foreach (var (reason, targetId) in targets)
        {
            using var response = await RawHub.SendAsync(host, HttpMethod.Post, sourceId, WireRoutes.TransfersSegment, token: null,
                new InitTransferRequest(targetId, 1000)).WaitAsync(TimeSpan.FromSeconds(30));
            answers[reason] = (response.StatusCode, await response.Content.ReadAsStringAsync());
        }

        Assert.All(answers, answer => Assert.Equal(HttpStatusCode.Conflict, answer.Value.Status));
        Assert.Single(answers.Values.Select(answer => answer.Body).Distinct());

        foreach (var (reason, targetId) in targets)
        {
            Assert.True(logs.Has(LogLevel.Warning, targetId.ToString()), $"The log does not name the target that is {reason}.");
        }
    }

    [Fact]
    public async Task ATargetThatIsAbsentOutOfReachOrGone_FailsTheClient_WithTheSameCategoryAndWords()
    {
        using var host = TestHubServerFactory.CreateHost(services => services.AddSingleton<IFlowControlService>(new Rules()));

        var sourceId = await RegisterAsync(host, [OpenGroup]);
        var targets = new Dictionary<string, Guid>
        {
            ["absent"] = Guid.NewGuid(),
            ["not authorized"] = await RegisterAsync(host, [ClosedGroup]),
            ["gone: no stream behind the registration"] = await RegisterAsync(host, [OpenGroup]),
        };

        var failures = new Dictionary<string, (HubRequestFailureCategory Category, string Message)>();
        foreach (var (reason, targetId) in targets)
        {
            using var response = await RawHub.SendAsync(host, HttpMethod.Post, sourceId, WireRoutes.TransfersSegment, token: null,
                new InitTransferRequest(targetId, 1000)).WaitAsync(TimeSpan.FromSeconds(30));
            var failure = await Assert.ThrowsAsync<HubRequestFailedException>(() => ControlChannel.EnsureAcceptedAsync(response));
            failures[reason] = (failure.Category, failure.Message);
        }

        Assert.All(failures.Values, failure => Assert.Equal(HubRequestFailureCategory.Refused, failure.Category));
        Assert.Single(failures.Values.Distinct());
    }

    [Theory]
    [InlineData("token expired")]
    [InlineData("holds no group")]
    public async Task ASourceAtFault_IsToldTheSameWhetherItsTargetExistsOrNot(string fault)
    {
        // A source whose request still attests its subject passes admission with a registration
        // that no longer grants it anything; what it is told must say nothing of its target.
        using var host = TestHubServerFactory.CreateHost();
        var sourceId = fault == "token expired"
            ? await RegisterAsync(host, [OpenGroup], DateTime.UtcNow.AddMinutes(-1))
            : await RegisterAsync(host, []);
        var present = await RegisterAsync(host, [OpenGroup]);

        var toPresent = await AnswerAsync(host, sourceId, present);
        var toAbsent = await AnswerAsync(host, sourceId, Guid.NewGuid());

        Assert.Equal(HttpStatusCode.Conflict, toPresent.Status);
        Assert.Equal(toPresent, toAbsent);
        Assert.DoesNotContain(TransferInitiator.TargetUnavailable, toPresent.Body);
    }

    [Fact]
    public async Task ASourceAtItsCeilingOfOpenTransfers_IsToldTheSameWhetherItsTargetExistsOrNot()
    {
        using var host = TestHubServerFactory.CreateHost(services =>
            services.Configure<AccessOptions>(options => options.MaxOpenTransfersPerClient = 1));
        var sourceId = await RegisterAsync(host, [OpenGroup]);
        var present = await RegisterAsync(host, [OpenGroup]);
        await host.Services.GetRequiredService<ITransferManager>()
            .RegisterParticipantsAsync("already-open", sourceId, present, openedBySender: true);

        var toPresent = await AnswerAsync(host, sourceId, present);
        var toAbsent = await AnswerAsync(host, sourceId, Guid.NewGuid());

        Assert.Equal(HttpStatusCode.TooManyRequests, toPresent.Status);
        Assert.Equal(toPresent, toAbsent);
    }

    [Fact]
    public async Task SelfTransfer_IsRefused_WithTargetUnavailable()
    {
        using var host = TestHubServerFactory.CreateHost();
        var sourceId = Guid.NewGuid();
        await using var stream = await RawHub.OpenAsync(host, sourceId, token: null, [OpenGroup]);

        var (status, body) = await AnswerAsync(host, sourceId, sourceId);

        Assert.Equal(HttpStatusCode.Conflict, status);
        Assert.Contains(TransferInitiator.TargetUnavailable, body);
    }

    private static async Task<(HttpStatusCode Status, string Body)> AnswerAsync(IHost host, Guid sourceId, Guid targetId)
    {
        using var response = await RawHub.SendAsync(host, HttpMethod.Post, sourceId, WireRoutes.TransfersSegment, token: null,
            new InitTransferRequest(targetId, 1000)).WaitAsync(TimeSpan.FromSeconds(30));
        return (response.StatusCode, await response.Content.ReadAsStringAsync());
    }

    private static async Task<Guid> RegisterAsync(IHost host, string[] groups, DateTime? tokenExpiry = null)
    {
        var clientId = Guid.NewGuid();
        await host.Services.GetRequiredService<IStateStore>().SaveClientAsync(new ClientRegistration(
            clientId, $"conn-{clientId}", groups.ToHashSet(), null, tokenExpiry, DateTime.UtcNow));
        return clientId;
    }
}
