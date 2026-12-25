namespace Interop;

// Generates the files written by Rust once for all tests
public sealed class RustFiles : IDisposable
{
    public string Dir { get; } = Path.Combine(Path.GetTempPath(), "litedb-interop", $"rust-{Guid.NewGuid():N}");

    public RustFiles() => Checker.Rust("generate", Dir);

    public void Dispose() => Directory.Delete(Dir, true);
}

public class InteropTests(RustFiles rustFiles) : IClassFixture<RustFiles>
{
    public static TheoryData<string> RustFileNames => new()
    {
        "rust-size-50.db", "rust-size-300.db", "rust-size-1000.db", "rust-size-3000.db",
        "rust-index-keys.db", "rust-id-keys.db",
    };

    [Fact]
    public void RustFileNamesAreAllGenerated()
    {
        var generated = Directory.GetFiles(rustFiles.Dir).Select(Path.GetFileName).Order();
        Assert.Equal(RustFileNames.Select(row => row.Data).Order(), generated);
    }

    // Rust writes, C# and Rust read
    [Theory]
    [MemberData(nameof(RustFileNames))]
    public void RustWrittenFile(string name)
    {
        var checker = new Checker();
        var file = checker.PathOf(name);
        File.Copy(Path.Combine(rustFiles.Dir, name), file);

        checker.Verify(name, file);
        checker.AssertPassed();
    }

    // C# writes, C# and Rust read
    [Theory]
    [InlineData("/Ordinal")]
    [InlineData("/IgnoreCase")]
    public void CSharpWrittenFile(string collation)
    {
        var checker = new Checker();
        var name = $"csharp-{collation.TrimStart('/').ToLowerInvariant()}.db";
        var created = CSharpFiles.Create(checker.PathOf(name), collation);

        // ordinal is the only collation the Rust implementation can look up indexes with
        checker.Verify(name, created, rustCheck: collation == "/Ordinal");
        checker.AssertPassed();
    }

}
