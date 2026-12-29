using System.Globalization;
using DataHub.Adapters;
using DataHub.Middleware;
using DataHub.Services;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.IdentityModel.Tokens;
using OpenTelemetry.Metrics;
using Serilog;
using TransportR.Auth.SimpleIdp;
using TransportR.Hub;
using TransportR.Storage.Redis;

var builder = WebApplication.CreateBuilder(args);

// StreamEndpoints.DisableKestrelLimits clears body-size and rate limits per streaming route;
// only KeepAliveTimeout is raised globally for long-lived connections.
builder.WebHost.ConfigureKestrel(options =>
{
    options.Limits.KeepAliveTimeout = TimeSpan.FromMinutes(10);
});

// OIDC authentication configuration (optional, disabled by default)
var enableAuth = builder.Configuration.GetValue<bool>("EnableAuth", false);
var enableEmbeddedIdp = builder.Configuration.GetValue<bool>("EnableEmbeddedIdp", false);
var hubPort = builder.Configuration.GetValue<int>("HUB_PORT", 5252);
var hubUrl = $"http://localhost:{hubPort}";
var idpUrl = enableEmbeddedIdp ? hubUrl : (builder.Configuration["Oidc:Authority"] ?? "http://localhost:5100");

// Embedded IDP Configuration (optional)
if (enableEmbeddedIdp)
{
    builder.Services.AddSimpleIdp(options =>
    {
        options.AddClient("sender", "sender-secret", "senders");
        options.AddClient("receiver", "receiver-secret", "receivers");
    });
    Console.WriteLine("Embedded IDP: ENABLED (SimpleIdp on this host)");
}

if (enableAuth)
{
    builder.Services.AddAuthentication(JwtBearerDefaults.AuthenticationScheme)
        .AddJwtBearer(options =>
        {
            options.Authority = idpUrl;
            options.RequireHttpsMetadata = false; // Allow HTTP for development (samples only)

            options.TokenValidationParameters = new TokenValidationParameters
            {
                ValidateIssuer = true,
                // OpenIddict issues tokens with issuer without trailing slash, but sometimes with
                ValidIssuers = new[] { idpUrl, idpUrl.TrimEnd('/') + "/" },
                ValidateAudience = false, // OpenIddict client_credentials doesn't set audience
                ValidateLifetime = true,
                ValidateIssuerSigningKey = true
            };
        });

    builder.Services.AddAuthorization();
    Console.WriteLine($"Authentication: ENABLED (IDP: {idpUrl})");
}
else
{
    Console.WriteLine("Authentication: DISABLED (Dev Mode)");
}

// CORS Configuration
builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
    {
        policy.AllowAnyHeader()
              .AllowAnyMethod()
              .AllowCredentials()
              .SetIsOriginAllowed(_ => true); // For development
    });
});

// Services
builder.Services.AddSingleton<ProgressMonitorService>();
builder.Services.AddSingleton<TransportR.Hub.IHubProgressMonitor, ProgressMonitorAdapter>();

// Register Serializer (required before AddDataHub)


// Add DataHub Library Services with identity provider configuration
var dataHubBuilder = builder.Services.AddDataHub();

// Shutdown bounds, for a run that stops a hub. Unset leaves the library's and the host's own.
var drainTimeoutSeconds = Environment.GetEnvironmentVariable("DRAIN_TIMEOUT_SECONDS");
if (!string.IsNullOrEmpty(drainTimeoutSeconds))
{
    var seconds = int.Parse(drainTimeoutSeconds, NumberStyles.None, CultureInfo.InvariantCulture);
    dataHubBuilder.ConfigureDataPlane(options => options.DrainTimeoutSeconds = seconds);
}

// Shorter than the library's, for a run that waits for the inactivity sweep.
var inactivityTimeoutSeconds = Environment.GetEnvironmentVariable("TRANSFER_INACTIVITY_TIMEOUT_SECONDS");
if (!string.IsNullOrEmpty(inactivityTimeoutSeconds))
{
    var seconds = int.Parse(inactivityTimeoutSeconds, NumberStyles.None, CultureInfo.InvariantCulture);
    dataHubBuilder.ConfigureDataPlane(options => options.TransferInactivityTimeoutSeconds = seconds);
}

var shutdownTimeoutSeconds = Environment.GetEnvironmentVariable("SHUTDOWN_TIMEOUT_SECONDS");
if (!string.IsNullOrEmpty(shutdownTimeoutSeconds))
{
    var timeout = TimeSpan.FromSeconds(int.Parse(shutdownTimeoutSeconds, NumberStyles.None, CultureInfo.InvariantCulture));
    builder.Services.Configure<HostOptions>(options => options.ShutdownTimeout = timeout);
}

// Configure State Store (InMemory vs TestProxy)
// Configure State Store (InMemory vs TestProxy vs Redis)
var testProxyUrl = Environment.GetEnvironmentVariable("USE_TEST_PROXY");
var redisConn = Environment.GetEnvironmentVariable("USE_REDIS");

if (!string.IsNullOrEmpty(redisConn))
{
    Console.WriteLine($"StateStore: Redis ({redisConn}) + Affinity Handoff");
    dataHubBuilder.UseRedisStore(redisConn);
    dataHubBuilder.UseAffinityHandoff();
}
else if (!string.IsNullOrEmpty(testProxyUrl))
{
    Console.WriteLine($"StateStore: TestProxy ({testProxyUrl}) + Affinity Handoff");
    dataHubBuilder.UseTestProxyStore(testProxyUrl);
    dataHubBuilder.UseAffinityHandoff();
}
else
{
    Console.WriteLine("StateStore: InMemory (Default)");
}

// Production mode keeps the JWT identity provider AddDataHub registers; development mode trusts the client's identity.
if (!enableAuth)
{
    dataHubBuilder.UseDevMode(options =>
    {
        options.DefaultGroups = new List<string> { "dev" };
        options.AllowAnonymous = false;
    });
}

// Flow Control Configuration (environment-driven)
var flowControlMode = Environment.GetEnvironmentVariable("FLOWCONTROL_MODE") ?? "default";

if (flowControlMode.Equals("none", StringComparison.OrdinalIgnoreCase))
{
    // No flow control - all transfers allowed
    Console.WriteLine("FlowControl: DISABLED (all transfers allowed)");
}
else
{
    Dictionary<string, GroupAccess> groups;

    if (flowControlMode.Equals("wildcard", StringComparison.OrdinalIgnoreCase))
    {
        // Wildcard mode - test group can send to everyone
        groups = new Dictionary<string, GroupAccess>
        {
            ["test"] = new GroupAccess { CanSendTo = new List<string> { "*" } },
            ["senders"] = new GroupAccess { CanSendTo = new List<string> { "receivers" } },
            ["receivers"] = new GroupAccess { CanSendTo = new List<string>() }
        };
        Console.WriteLine("FlowControl: WILDCARD (test -> *)");
    }
    else
    {
        // Default mode - senders can send to receivers
        groups = new Dictionary<string, GroupAccess>
        {
            ["senders"] = new GroupAccess { CanSendTo = new List<string> { "receivers" } },
            ["receivers"] = new GroupAccess { CanSendTo = new List<string>() }
        };
        Console.WriteLine("FlowControl: DEFAULT (senders -> receivers)");
    }

    dataHubBuilder.UseFlowControl(rules => rules.Groups = groups);
}

// OpenTelemetry Configuration
builder.Services.AddOpenTelemetry()
    .WithMetrics(metrics =>
    {
        metrics.AddMeter(TransportRHubDiagnostics.MeterName);
    });

builder.Services.AddHealthChecks()
    .AddDataHub();

// Serilog configuration
var outputDir = Environment.GetEnvironmentVariable("OUTPUT_DIR") ?? "output";
Directory.CreateDirectory(outputDir);
var logFile = Path.Combine(outputDir, "hub.log");

Log.Logger = new LoggerConfiguration()
    .ReadFrom.Configuration(builder.Configuration)
    .WriteTo.File(logFile, rollingInterval: RollingInterval.Day)
    .CreateLogger();

builder.Host.UseSerilog();

var app = builder.Build();

// Middleware for operation identifiers
app.UseMiddleware<TransferIdMiddleware>();

// CORS
app.UseCors();

// Authentication (if enabled)
if (enableAuth)
{
    app.UseAuthentication();
    app.UseAuthorization();
}

// Map Embedded IDP endpoints if enabled
if (enableEmbeddedIdp)
{
    app.MapSimpleIdp();
}

app.MapDataHub(requireAuth: enableAuth);
app.MapHealthChecks("/health/ready");

// Health endpoint to check service is online
app.MapGet("/health", () => new
{
    status = "healthy",
    timestamp = DateTime.UtcNow,
    authEnabled = enableAuth
});

// Information endpoint
app.MapGet("/", () => new
{
    service = "TransportR Hub",
    version = "1.0.0",
    healthEndpoint = "/health",
    authenticationEnabled = enableAuth
});

var logger = app.Services.GetRequiredService<ILogger<Program>>();
logger.LogInformation("=== TransportR Hub started ===");
logger.LogInformation("Identity Mode: {Mode}", enableAuth ? "JWT (Authentication)" : "Dev (Client-Provided)");

app.Run();
