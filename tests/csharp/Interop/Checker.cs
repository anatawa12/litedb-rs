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

    // C# LiteDB opens the log file as `<name>-log<ext>` next to the data file
    public static string LogOf(string path) =>
        Path.Combine(Path.GetDirectoryName(path)!, Path.GetFileNameWithoutExtension(path) + "-log" + Path.GetExtension(path));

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

    // Runs the Crash project, which changes the database and exits without closing it
    public static void CrashWithCSharp(string mode, string path)
    {
        var info = new ProcessStartInfo(Env.DotnetHost);
        info.ArgumentList.Add(Path.Combine(AppContext.BaseDirectory, "Crash.dll"));
        info.ArgumentList.Add(mode);
        info.ArgumentList.Add(path);
        using var child = Process.Start(info)!;
        child.WaitForExit();
        if (child.ExitCode != 0) throw new Exception($"exited with {child.ExitCode}");
        var log = LogOf(path);
        if (!File.Exists(log) || new FileInfo(log).Length == 0) throw new Exception("no log file is left");
    }

    public static bool HasZeroedPage(string path)
    {
        var data = File.ReadAllBytes(path);
        for (var offset = 8192; offset + 8192 <= data.Length; offset += 8192)
            if (data.AsSpan(offset, 8192).IndexOfAnyExcept((byte)0) == -1)
                return true;
        return false;
    }

    static Collation FileCollation(string path)
    {
        using var stream = File.OpenRead(path);
        var header = new byte[88];
        stream.ReadExactly(header);
        return new Collation(BitConverter.ToInt32(header, 80), (CompareOptions)BitConverter.ToInt32(header, 84));
    }

    static readonly int[] FreeDataSlots = { (int)(8160 * .90), (int)(8160 * .75), (int)(8160 * .60), (int)(8160 * .30) };

    static int DataSlot(int freeBytes)
    {
        for (var i = 0; i < FreeDataSlots.Length; i++)
            if (freeBytes >= FreeDataSlots[i]) return i;
        return 4;
    }

    // Checks the page structure C# relies on when it writes: free page slots and free list links.
    public void VerifyPages(string label, string path)
    {
        using var db = Open(path);
        db.Checkpoint();
        var pages = db.Execute("SELECT $ FROM $dump").ToEnumerable()
            .Where(p => p["_origin"].AsString == "Data")
            .ToDictionary(p => p["pageID"].AsInt32, p => p.AsDocument);

        BsonDocument Page(int id) => pages.TryGetValue(id, out var page) ? page : null;

        var reachable = new HashSet<int>();

        void Walk(string list, int head, int expectedSlot)
        {
            var prev = -1;
            for (var id = head; id != -1;)
            {
                var page = Page(id);
                if (page == null) { Fail($"{label}: {list} links to missing page {id}"); return; }
                if (!reachable.Add(id)) { Fail($"{label}: {list} has a loop or a shared page at {id}"); return; }
                if (page["slot"].AsInt32 != expectedSlot) Fail($"{label}: page {id} in {list} has slot {page["slot"]}");
                if (page["prevPageID"].AsInt32 != prev) Fail($"{label}: page {id} in {list} has prev {page["prevPageID"]}, expected {prev}");
                prev = id;
                id = page["nextPageID"].AsInt32;
            }
        }

        foreach (var col in pages.Values.Where(p => p["pageType"].AsString == "Collection"))
        {
            var dataLists = col["dataPageList"].AsArray;
            for (var slot = 0; slot < dataLists.Count; slot++)
                Walk($"{col["collection"]} data list {slot}", dataLists[slot].AsInt32, slot);
            foreach (var index in col["indexes"].AsArray)
                Walk($"{col["collection"]} index {index["name"]} list", index["freeIndexPageList"].AsInt32, 0);
        }

        foreach (var page in pages.Values)
        {
            var id = page["pageID"].AsInt32;
            var free = page["freeBytes"].AsInt32;
            switch (page["pageType"].AsString)
            {
                case "Data":
                    if (page["slot"].AsInt32 != DataSlot(free)) Fail($"{label}: data page {id} has slot {page["slot"]} with {free} free bytes");
                    if (!reachable.Contains(id)) Fail($"{label}: data page {id} is not in any free list");
                    break;
                case "Index":
                    var slot = free >= 1400 ? 0 : 1;
                    if (page["slot"].AsInt32 != slot) Fail($"{label}: index page {id} has slot {page["slot"]} with {free} free bytes");
                    if (slot == 0 && !reachable.Contains(id)) Fail($"{label}: index page {id} is not in the free list");
                    break;
            }
        }
    }

    // Checks every document is found through every index and indexes are sorted as C# sorts.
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

                foreach (var doc in docs)
                {
                    var key = keyOf.ExecuteScalar(doc, collation);
                    if (!Env.IsUtc && key.IsDateTime && (key.AsDateTime == DateTime.MinValue || key.AsDateTime == DateTime.MaxValue))
                        continue;
                    if (!col.Find(Query.EQ(expression, key)).Any(found => found["_id"] == doc["_id"]))
                        Fail($"{label}: {name} {doc["_id"]} not found by index {index["name"]} with key {key}");
                }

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

    public void CompareContents(string label, string expectedPath, string actualPath)
    {
        Dictionary<string, List<string>> Read(string path)
        {
            using var db = Open(path);
            return db.GetCollectionNames().ToDictionary(
                name => name,
                name => db.GetCollection(name).FindAll().Select(d => JsonSerializer.Serialize(d)).OrderBy(s => s, StringComparer.Ordinal).ToList());
        }

        var expected = Read(expectedPath);
        var actual = Read(actualPath);
        foreach (var name in expected.Keys.Union(actual.Keys))
        {
            var e = expected.GetValueOrDefault(name) ?? new List<string>();
            var a = actual.GetValueOrDefault(name) ?? new List<string>();
            foreach (var missing in e.Except(a).Take(5)) Fail($"{label}: {name} is missing {missing}");
            foreach (var extra in a.Except(e).Take(5)) Fail($"{label}: {name} has extra {extra}");
        }
    }

    public void Verify(string label, string path, bool rustCheck = true)
    {
        Step($"{label}: pages", () => VerifyPages(label, path));
        Step($"{label}: contents", () =>
        {
            var counts = VerifyContents(label, path);
            if (rustCheck) RustCheck(label, path, counts);
        });
    }

    // Inserts, updates and deletes documents of various sizes like an application would.
    public void Stress(string label, string path)
    {
        using var db = Open(path);
        var col = db.GetCollection("projects");
        var random = new Random(12345);
        string Pad(int max) => new string('s', random.Next(1, max));

        Step($"{label}: insert", () =>
        {
            for (var i = 0; i < 200; i++)
                col.Insert(new BsonDocument { ["Path"] = $"C:\\Stress\\Project {i}", ["Pad"] = Pad(9000) });
        });
        Step($"{label}: update", () =>
        {
            foreach (var doc in col.FindAll().ToList())
            {
                doc["Pad"] = Pad(12000);
                col.Update(doc);
            }
        });
        Step($"{label}: delete", () =>
        {
            foreach (var doc in col.FindAll().ToList().Where((_, i) => i % 3 == 0))
                col.Delete(doc["_id"]);
        });
        Step($"{label}: insert large", () =>
        {
            for (var i = 0; i < 20; i++)
                col.Insert(new BsonDocument { ["Path"] = $"C:\\Stress\\Large {i}", ["Pad"] = Pad(40000) });
        });
        Step($"{label}: ensure index", () => col.EnsureIndex("Path", "$.Path"));
    }

    // Changes the file with Rust as vrc-get does, then checks C# can still read and write it
    public void RustModifyThenCSharp(string label, string input, string log = null)
    {
        var modified = PathOf(Path.GetFileNameWithoutExtension(input) + "-rust.db");
        Step($"{label}: rust modify", () =>
        {
            if (log == null) Rust("modify", input, modified);
            else Rust("modify", input, modified, log);
        });
        if (!File.Exists(modified)) return;
        Verify(label + " after rust changes", modified);
        Stress(label + " after rust changes", modified);
        Verify(label + " after rust and C# changes", modified);
    }
}
