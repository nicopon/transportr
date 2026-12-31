using System.Text.RegularExpressions;
using TransportR.Tests.Infrastructure;

namespace TransportR.Tests;

/// <summary>
/// Holds every C# block of the documentation to the code <c>TransportR.DocSnippets</c> compiles.
/// </summary>
/// <remarks>
/// Indentation aside, the lines of a block have to follow one another in one file of that project. A block's
/// <c>using</c> directives are not compared, so one that is missing from a page goes unseen. The root README's
/// Quick Start is held by <see cref="ReadmeQuickStartTests"/>, which also runs it.
/// </remarks>
public sealed class DocSnippetsTests
{
    [Fact]
    public void Every_CSharp_Block_Of_The_Documentation_Is_Compiled()
    {
        Assert.NotNull(Checkout.Root);
        var compiled = Directory
            .EnumerateFiles(Path.Combine(Checkout.Root!, "tests", "TransportR.DocSnippets"), "*.cs")
            .Select(file => Flattened(File.ReadAllText(file)))
            .ToList();

        var blocks = Pages().SelectMany(Blocks).ToList();
        Assert.NotEmpty(blocks);

        var unknown = blocks
            .Where(block => !compiled.Any(file => file.Contains(Flattened(block.Code), StringComparison.Ordinal)))
            .Select(block => $"{block.Page}:{block.Line}")
            .ToList();
        Assert.True(unknown.Count == 0, $"Not in tests/TransportR.DocSnippets, which has to compile it: {string.Join(", ", unknown)}");
    }

    private static IEnumerable<string> Pages() =>
        Directory.EnumerateFiles(Checkout.Root!, "*.md")
            .Concat(Directory.EnumerateDirectories(Path.Combine(Checkout.Root!, "src"))
                .Select(project => Path.Combine(project, "README.md"))
                .Where(File.Exists));

    private static IEnumerable<(string Page, int Line, string Code)> Blocks(string path)
    {
        var page = Path.GetRelativePath(Checkout.Root!, path);
        var text = File.ReadAllText(path).ReplaceLineEndings("\n");
        var quickStart = page == "README.md"
            ? Regex.Match(text, @"^## Quick Start\n.*?(?=^## )", RegexOptions.Multiline | RegexOptions.Singleline)
            : Match.Empty;

        return Regex.Matches(text, @"^ *```csharp\n(?<code>.*?)^ *```$", RegexOptions.Multiline | RegexOptions.Singleline)
            .Where(block => !quickStart.Success || block.Index < quickStart.Index || block.Index >= quickStart.Index + quickStart.Length)
            .Select(block => (page, 1 + text.AsSpan(0, block.Index).Count('\n'), block.Groups["code"].Value));
    }

    /// <summary>The lines of <paramref name="code"/> without their indentation, blank lines and <c>using</c> directives.</summary>
    private static string Flattened(string code) =>
        "\n" + string.Join('\n', code.ReplaceLineEndings("\n").Split('\n')
            .Select(line => line.Trim())
            .Where(line => line.Length > 0 && !Regex.IsMatch(line, @"^using [\w.]+;$"))) + "\n";
}
