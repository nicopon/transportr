using Microsoft.Extensions.DependencyInjection;
using TransportR.Hub;

namespace TransportR.DocSnippets;

/// <summary>
/// The flow control snippet of <c>SecurityArchitecture.md</c> ("Group Access Rules"), compiled.
/// <c>DocSnippetsTests</c> fails when the document shows other code.
/// </summary>
internal static class SecurityFlowControl
{
    public static void Register(IServiceCollection services)
    {
        var builder = new { Services = services };

        builder.Services.AddDataHub().UseFlowControl(rules =>
        {
            rules.Groups["senders"]   = new GroupAccess { CanSendTo = ["receivers"] };
            rules.Groups["receivers"] = new GroupAccess { CanSendTo = [] };
        });
    }
}
