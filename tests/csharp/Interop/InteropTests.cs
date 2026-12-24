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
        "rust-mixed-sizes.db",
        "rust-index-keys.db", "rust-id-keys.db",
    };

    [Fact]
    public void RunsInUtc()
    {
        if (!Env.IsUtc && OperatingSystem.IsWindows())
            Assert.Skip("not running in UTC; index lookups of DateTime.MinValue/MaxValue are skipped");
        Assert.True(Env.IsUtc);
    }

    [Fact]
    public void RustFileNamesAreAllGenerated()
    {
        var generated = Directory.GetFiles(rustFiles.Dir).Select(Path.GetFileName).Order();
        Assert.Equal(RustFileNames.Select(row => row.Data).Order(), generated);
    }

    // Rust writes, C# reads and writes, Rust reads
    [Theory]
    [MemberData(nameof(RustFileNames))]
    public void RustWrittenFile(string name)
    {
        var checker = new Checker();
        var file = checker.PathOf(name);
        File.Copy(Path.Combine(rustFiles.Dir, name), file);

        checker.Verify(name, file);
        var stressed = checker.Copy(file, "stressed");
        checker.Stress(name, stressed);
        checker.Verify(name + " after C# changes", stressed);
        checker.AssertPassed();
    }

    // C# writes, Rust changes as vrc-get does, C# reads and writes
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
        checker.RustModifyThenCSharp(name, created);
        checker.AssertPassed();
    }

    // C# leaves the log file, Rust reads it
    [Fact]
    public void CSharpLeavesLog()
    {
        var checker = new Checker();
        const string name = "csharp-crash.db";
        var created = CSharpFiles.Create(checker.PathOf(name), "/Ordinal");
        var log = Checker.LogOf(created);
        Checker.CrashWithCSharp("changes", created);

        // what C# LiteDB sees: it applies the log when it opens the file
        var expected = checker.PathOf("csharp-crash-expected.db");
        File.Copy(created, expected);
        File.Copy(log, Checker.LogOf(expected));
        checker.Verify(name + " opened by C#", expected, rustCheck: false);

        var applied = checker.PathOf("csharp-crash-applied.db");
        checker.Step($"{name}: rust apply log", () => Checker.Rust("apply-log", created, log, applied));
        if (File.Exists(applied))
        {
            // stopping after writing the applied data file but before removing the log must be safe
            var appliedWithLog = checker.PathOf("csharp-crash-applied-with-log.db");
            File.Copy(applied, appliedWithLog);
            File.Copy(log, Checker.LogOf(appliedWithLog));

            checker.Verify(name + " with log applied by rust", applied);
            checker.Step($"{name}: compare contents", () => checker.CompareContents(name, expected, applied));
            checker.Verify(name + " with log applied by rust and the old log", appliedWithLog, rustCheck: false);
            checker.Step($"{name}: compare contents with the old log", () => checker.CompareContents(name + " with the old log", expected, appliedWithLog));
        }

        checker.RustModifyThenCSharp(name, created, log);
        checker.AssertPassed();
    }

    // C# leaves a zeroed page, Rust reads it
    [Fact]
    public void CSharpLeavesZeroedPage()
    {
        var checker = new Checker();
        const string name = "csharp-zeroed.db";
        var created = checker.PathOf(name);
        var log = Checker.LogOf(created);
        Checker.CrashWithCSharp("uncommitted", created);

        var checkpointed = checker.PathOf("csharp-zeroed-checkpointed.db");
        File.Copy(created, checkpointed);
        File.Copy(log, Checker.LogOf(checkpointed));
        using (var db = Checker.Open(checkpointed)) db.Checkpoint();
        Assert.True(Checker.HasZeroedPage(checkpointed), "C# LiteDB left no zeroed page");

        // the page list check of $dump cannot handle zeroed pages
        checker.Step($"{name}: contents", () =>
        {
            var counts = checker.VerifyContents(name, checkpointed);
            Assert.Equal(2, counts.GetValueOrDefault("committed"));
            Assert.Equal(1, counts.GetValueOrDefault("uncommitted"));
            checker.RustCheck(name, checkpointed, counts);
        });

        var applied = checker.PathOf("csharp-zeroed-applied.db");
        checker.Step($"{name}: rust apply log", () => Checker.Rust("apply-log", created, log, applied));
        if (File.Exists(applied))
        {
            checker.Step($"{name}: compare contents", () => checker.CompareContents(name, checkpointed, applied));
            checker.Step($"{name}: rust check after applying log",
                () => checker.RustCheck(name + " with log applied by rust", applied, checker.VerifyContents(name, applied)));
        }

        checker.RustModifyThenCSharp(name, checkpointed);
        checker.AssertPassed();
    }
}
