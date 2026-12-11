namespace TransportR.Tests.Infrastructure;

/// <summary>The checkout the tests were built in, for one that reads a document or a tool of the repository.</summary>
internal static class Checkout
{
    /// <summary>The directory of <c>TransportR.sln</c>, or null for binaries that run away from it.</summary>
    public static string? Root { get; } = Find();

    private static string? Find()
    {
        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir != null; dir = dir.Parent)
        {
            if (File.Exists(Path.Combine(dir.FullName, "TransportR.sln"))) return dir.FullName;
        }

        return null;
    }
}
