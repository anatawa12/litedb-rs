// Changes a database and exits without closing it, so C# LiteDB leaves the log file.
// usage: Crash <mode> <database>

using LiteDB;

var path = args[1];
switch (args[0])
{
    // Allocates a page in a transaction and exits before committing it while another transaction
    // allocates a later page and commits, so C# LiteDB leaves a zeroed page after checkpoint
    case "uncommitted":
    {
        // fill the first data page of each collection so the next documents need new pages
        using (var setup = new LiteDatabase($"Filename={path};Connection=direct"))
        {
            setup.GetCollection("committed").Insert(new BsonDocument { ["_id"] = 0, ["Pad"] = new string('c', 5000) });
            setup.GetCollection("uncommitted").Insert(new BsonDocument { ["_id"] = 0, ["Pad"] = new string('u', 5000) });
        }

        var db = new LiteDatabase($"Filename={path};Connection=direct");
        var allocated = new ManualResetEventSlim();
        new Thread(() =>
        {
            db.BeginTrans();
            db.GetCollection("uncommitted").Insert(new BsonDocument { ["_id"] = 1, ["Pad"] = new string('u', 5000) });
            allocated.Set();
            Thread.Sleep(Timeout.Infinite);
        }) { IsBackground = true }.Start();
        allocated.Wait();
        db.GetCollection("committed").Insert(new BsonDocument { ["_id"] = 1, ["Pad"] = new string('c', 5000) });
        break;
    }

    default:
        Console.Error.WriteLine($"unknown mode {args[0]}");
        return 2;
}

Environment.Exit(0);
return 0;
