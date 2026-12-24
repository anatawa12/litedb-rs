using LiteDB;

namespace Interop;

static class CSharpFiles
{
    // Doubles here must be exact in binary: .NET 11 changed Convert.ToDecimal(double), which C# LiteDB uses to compare
    // numbers of different types, and we follow .NET 8, which VCC uses.
    static readonly BsonValue[] KeyValues = new BsonValue[]
    {
        BsonValue.Null, 1, 2L, 1.5, -3, 3.0, 4.25m, "", "a", "B", "b", "My-Project", "my_project", "MyProject2",
        "\u00e4", "\ue000", "\U00010000",
        new byte[] { 1, 2, 3 }, new byte[0],
        new ObjectId("6633bc668a6a1d232ab01371"), new ObjectId("000000000000000000000001"),
        new Guid("00000001-0000-0000-0000-0000000000ff"), new Guid("000000ff-0000-0000-0000-000000000001"),
        new DateTime(2024, 1, 1, 0, 0, 0, DateTimeKind.Utc), new DateTime(1999, 12, 31, 0, 0, 0, DateTimeKind.Utc),
        true, false,
        DateTime.MinValue, DateTime.MaxValue,
        new DateTime(1601, 1, 1, 0, 0, 0, DateTimeKind.Utc), new DateTime(1960, 1, 1, 0, 0, 0, DateTimeKind.Utc),
        new ObjectId("7fffffff0000000000000000"), new ObjectId("800000000000000000000000"), new ObjectId("ffffffff0000000000000000"),
        new ObjectId("6633bc661234567fff000001"), new ObjectId("6633bc661234568000000001"), new ObjectId("6633bc66123456ffff000001"),
    }.Concat(Guids()).ToArray();

    // .NET compares GUIDs by little-endian fields, so the byte order and the field order differ here
    static IEnumerable<BsonValue> Guids()
    {
        foreach (var index in new[] { 0, 1, 4, 5, 6, 7 })
        {
            var bytes = new byte[16];
            bytes[index] = 1;
            yield return new Guid(bytes);
        }
        var random = new Random(42);
        for (var i = 0; i < 16; i++)
        {
            var bytes = new byte[16];
            random.NextBytes(bytes);
            yield return new Guid(bytes);
        }
    }

    public static string Create(string path, string collation)
    {
        using var db = new LiteDatabase($"Filename={path};Connection=direct;Collation={collation}");
        var projects = db.GetCollection("projects");
        var owners = new[] { "Alice", "bob", "Carol", "dave" };
        for (var i = 0; i < 200; i++)
        {
            projects.Insert(new BsonDocument
            {
                ["Path"] = $"C:\\Users\\{owners[i % 4]}\\Unity Projects\\My-Project_{i}",
                ["K"] = KeyValues[i % KeyValues.Length],
                ["Pad"] = new string('c', i * 37 % 4000),
            });
        }
        projects.EnsureIndex("Path", "$.Path");
        projects.EnsureIndex("K", "$.K");

        var versions = db.GetCollection("unityVersions");
        versions.Insert(new BsonDocument { ["Path"] = "C:\\Unity\\2022.3.22f1\\Editor\\Unity.exe", ["Version"] = "2022.3.22f1" });
        versions.EnsureIndex("Version", "$.Version");

        // string _id is ordered by the collation
        var names = db.GetCollection("names");
        foreach (var id in new[] { "apple", "Banana", "cherry", "Date", "date2", "Éclair", "eclair", "_under", "-dash", "10", "9" })
            names.Insert(new BsonDocument { ["_id"] = id });
        return path;
    }
}
