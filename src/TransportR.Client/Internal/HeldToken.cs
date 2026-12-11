namespace TransportR.Client.Internal;

/// <summary>
/// A token as it was obtained: its expiry, when this client can read it, and the instant past which
/// another is asked for.
/// </summary>
/// <remarks>
/// That instant is fixed here, once. <see cref="TokenRenewer.Advance"/> halves what is left of the
/// token: worked out again at each request, it would move with the clock and never be reached.
/// </remarks>
internal sealed class HeldToken
{
    public HeldToken(string token, TimeSpan threshold, TimeProvider time)
    {
        Value = token;
        Expiry = JwtHelper.ExtractExpiry(token);
        if (Expiry is { } at) RenewalDue = TokenRenewer.DueAt(at, time.GetUtcNow().UtcDateTime, threshold);
    }

    public string Value { get; }

    public DateTime? Expiry { get; }

    public DateTime? RenewalDue { get; }
}
