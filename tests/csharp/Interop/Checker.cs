using System.Diagnostics;
using System.Globalization;
using System.Runtime.CompilerServices;
using LiteDB;

namespace Interop;

// Collects every problem found in a test instead of stopping at the first, and gives each test its own directory.
sealed class Checker
{
    readonly List<string> _failures = new();
    readonly ITestOutputHelper _output = TestContext.Current.TestOutputHelper;

    public string Work { get; }

    public Checker([CallerMemberName] string test = "")
    {
        Work = Path.Combine(Path.GetTempPath(), "litedb-interop", $"{test}-{Guid.NewGuid():N}");
        Directory.CreateDirectory(Work);
    }

    public void Fail(string message)
    {
        _failures.Add(message);
        _output?.WriteLine($"FAIL {message}");
    }

    public void Step(string name, Action action)
    {
        try
        {
            action();
        }
        catch (Exception e)
        {
            Fail($"{name}: {e.GetType().Name}: {e.Message}");
        }
    }

    // keeps the files of a failed test to look into
    public void AssertPassed()
    {
        if (_failures.Count != 0)
            Assert.Fail($"{_failures.Count} failures; files are in {Work}\n{string.Join("\n", _failures)}");
        Directory.Delete(Work, true);
    }

    public string PathOf(string name) => Path.Combine(Work, name);

    public string Copy(string from, string suffix)
    {
        var to = PathOf(Path.GetFileNameWithoutExtension(from) + "-" + suffix + ".db");
        File.Copy(from, to, true);
        return to;
    }

    public static LiteDatabase Open(string path) => new($"Filename={path};Connection=direct");

    public static string Rust(params string[] rustArgs)
    {
        var info = new ProcessStartInfo(Env.RustBin) { RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (var arg in rustArgs) info.ArgumentList.Add(arg);
        using var process = Process.Start(info)!;
        var stderrTask = process.StandardError.ReadToEndAsync();
        var stdout = process.StandardOutput.ReadToEnd();
        var stderr = stderrTask.Result;
        process.WaitForExit();
        if (process.ExitCode != 0) throw new Exception($"rust {string.Join(" ", rustArgs)} exited with {process.ExitCode}: {stderr.Trim()}");
        return stdout;
    }

    static Collation FileCollation(string path)
    {
        using var stream = File.OpenRead(path);
        var header = new byte[88];
        stream.ReadExactly(header);
        return new Collation(BitConverter.ToInt32(header, 80), (CompareOptions)BitConverter.ToInt32(header, 84));
    }

    // Checks indexes are sorted as C# sorts.
    public Dictionary<string, int> VerifyContents(string label, string path)
    {
        var collation = FileCollation(path);
        var counts = new Dictionary<string, int>();
        using var db = Open(path);
        var indexes = db.Execute("SELECT $ FROM $indexes").ToEnumerable().ToList();
        foreach (var name in db.GetCollectionNames())
        {
            var col = db.GetCollection(name);
            var docs = col.FindAll().ToList();
            counts[name] = docs.Count;

            foreach (var index in indexes.Where(i => i["collection"].AsString == name))
            {
                var expression = index["expression"].AsString;
                var keyOf = BsonExpression.Create(expression);

                var ordered = col.Find(Query.All(expression)).Select(d => keyOf.ExecuteScalar(d, collation)).ToList();
                if (ordered.Count != docs.Count) Fail($"{label}: {name} index {index["name"]} has {ordered.Count} of {docs.Count} documents");
                for (var i = 1; i < ordered.Count; i++)
                    if (ordered[i - 1].CompareTo(ordered[i], collation) > 0)
                        Fail($"{label}: {name} index {index["name"]} has {ordered[i - 1]} before {ordered[i]}");
            }
        }

        return counts;
    }

    public void RustCheck(string label, string path, Dictionary<string, int> expected)
    {
        var actual = Rust("check", path).Split('\n', StringSplitOptions.RemoveEmptyEntries)
            .Select(line => line.Split('\t'))
            .ToDictionary(parts => parts[0], parts => int.Parse(parts[1]));
        foreach (var (name, count) in expected)
            if (!actual.TryGetValue(name, out var rustCount) || rustCount != count)
                Fail($"{label}: rust sees {(actual.ContainsKey(name) ? actual[name] : 0)} documents in {name}, C# sees {count}");
    }

    public void Verify(string label, string path, bool rustCheck = true)
    {
        Step($"{label}: contents", () =>
        {
            var counts = VerifyContents(label, path);
            if (rustCheck) RustCheck(label, path, counts);
        });
    }

}
