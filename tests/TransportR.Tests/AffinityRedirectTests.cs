using System.Net;
using System.Net.Http.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using TransportR.Hub;
using TransportR.Protocol;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// A sender whose receiver's stream another instance holds is answered with a 421 naming the cookie
/// the receiver registered with: the client keeps its other cookies, so a load balancer that routes on
/// another name would bring the request back. Two hosts over one store stand for two instances; no load
/// balancer runs, so where a request lands is the test's choice.
/// </summary>
public class AffinityRedirectTests
{
    [Fact]
    public async Task TheRedirect_NamesTheCookieTheReceiverRegisteredWith()
    {
        var (a, b) = TwoInstances();
        using (a)
        using (b)
        {
            var receiverId = Guid.NewGuid();
            var senderId = Guid.NewGuid();
            await using var receiver = await RawHub.OpenWithCookieAsync(a, receiverId, "ARRAffinity=a");
            await using var sender = await RawHub.OpenWithCookieAsync(b, senderId, "ARRAffinity=b");

            using var response = await OpenTransferAsync(b, senderId, receiverId, "ARRAffinity=b");

            Assert.Equal(HttpStatusCode.MisdirectedRequest, response.StatusCode);
            Assert.Equal(new AffinityRedirect("ARRAffinity", "a"),
                await response.Content.ReadFromJsonAsync<AffinityRedirect>(ControlPlane.Json));
        }
    }

    [Fact]
    public async Task TheRedirect_NamesTheCustomCookie_WhenTheReceiverCameWithIt()
    {
        var (a, b) = TwoInstances(options => options.CustomCookieName = "X");
        using (a)
        using (b)
        {
            var receiverId = Guid.NewGuid();
            var senderId = Guid.NewGuid();
            await using var receiver = await RawHub.OpenWithCookieAsync(a, receiverId, "ARRAffinity=other; X=a");
            await using var sender = await RawHub.OpenWithCookieAsync(b, senderId, "X=b");

            using var response = await OpenTransferAsync(b, senderId, receiverId, "X=b");

            Assert.Equal(HttpStatusCode.MisdirectedRequest, response.StatusCode);
            Assert.Equal(new AffinityRedirect("X", "a"),
                await response.Content.ReadFromJsonAsync<AffinityRedirect>(ControlPlane.Json));
        }
    }

    [Fact]
    public async Task ARequestThatAlreadyCarriesTheReceiversCookie_IsNotRedirectedAgain_AndIsRefused()
    {
        var (a, b) = TwoInstances();
        using (a)
        using (b)
        {
            var receiverId = Guid.NewGuid();
            var senderId = Guid.NewGuid();
            await using var receiver = await RawHub.OpenWithCookieAsync(a, receiverId, "ARRAffinity=a");
            await using var sender = await RawHub.OpenWithCookieAsync(b, senderId, "ARRAffinity=b");

            // What a redirected request carries; only a load balancer would take it to A.
            using var response = await OpenTransferAsync(b, senderId, receiverId, "ARRAffinity=a");

            await AssertRefusedAsync(response);
        }
    }

    [Fact]
    public async Task ARegistrationThatNamesNoCookie_IsNotRedirectedTo()
    {
        var (a, b) = TwoInstances();
        using (a)
        using (b)
        {
            var receiverId = Guid.NewGuid();
            var senderId = Guid.NewGuid();
            await using var receiver = await RawHub.OpenWithCookieAsync(a, receiverId, "ARRAffinity=a");
            await using var sender = await RawHub.OpenWithCookieAsync(b, senderId, "ARRAffinity=b");

            // As an instance that predates the cookie's name writes it: the value alone.
            var store = a.Services.GetRequiredService<IStateStore>();
            var registered = await store.GetClientAsync(receiverId);
            await store.SaveClientAsync(registered! with { AffinityCookieName = null });

            using var response = await OpenTransferAsync(b, senderId, receiverId, "ARRAffinity=b");

            await AssertRefusedAsync(response);
        }
    }

    private static (IHost A, IHost B) TwoInstances(Action<AffinityOptions>? configure = null)
    {
        var store = new InMemoryStateStore();
        IHost Instance() => TestHubServerFactory.CreateHost(services =>
        {
            services.Replace(ServiceDescriptor.Singleton<IStateStore>(store));
            new DataHubBuilder(services).UseAffinityHandoff(configure);
        });

        return (Instance(), Instance());
    }

    private static Task<HttpResponseMessage> OpenTransferAsync(IHost host, Guid senderId, Guid receiverId, string cookie) =>
        RawHub.SendAsync(host, HttpMethod.Post, senderId, WireRoutes.TransfersSegment, token: null,
            new InitTransferRequest(receiverId, 5000), cookie).WaitAsync(TimeSpan.FromSeconds(30));

    private static async Task AssertRefusedAsync(HttpResponseMessage response)
    {
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        var error = await response.Content.ReadFromJsonAsync<HubError>(ControlPlane.Json);
        Assert.Equal(HubErrorCode.Refused, error!.Code);
    }
}
