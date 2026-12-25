using System.Runtime.CompilerServices;

namespace Interop;

static class Env
{
    // Outside UTC, C# LiteDB cannot find DateTime.MinValue/MaxValue through an index even in files it wrote,
    // since it converts them between local time and UTC inconsistently. Run in UTC so that does not hide our problems.
    // .NET reads TZ for the local time zone only on Unix.
    [ModuleInitializer]
    internal static void UseUtc()
    {
        if (OperatingSystem.IsWindows()) return;
        Environment.SetEnvironmentVariable("TZ", "UTC");
        TimeZoneInfo.ClearCachedData();
    }

    // when false, index lookups of DateTime.MinValue/MaxValue are skipped
    public static bool IsUtc => TimeZoneInfo.Local.BaseUtcOffset == TimeSpan.Zero && !TimeZoneInfo.Local.SupportsDaylightSavingTime;

    // the `interop` example binary: INTEROP_RUST_BIN, or target/debug/examples/interop of this repository
    public static string RustBin { get; } = FindRustBin();

    // the same dotnet as this process if possible, to run the Crash project on the same runtime
    public static string DotnetHost { get; } =
        Path.GetFileNameWithoutExtension(Environment.ProcessPath) == "dotnet" ? Environment.ProcessPath
        : Environment.GetEnvironmentVariable("DOTNET_HOST_PATH") is { Length: > 0 } host ? host
        : "dotnet";

    static string FindRustBin()
    {
        var exe = OperatingSystem.IsWindows() ? ".exe" : "";
        if (Environment.GetEnvironmentVariable("INTEROP_RUST_BIN") is { Length: > 0 } path)
            return File.Exists(path) || !File.Exists(path + exe) ? Path.GetFullPath(path) : Path.GetFullPath(path + exe);

        for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir != null; dir = dir.Parent)
            if (File.Exists(Path.Combine(dir.FullName, "Cargo.toml")))
                return Path.Combine(dir.FullName, "target", "debug", "examples", "interop" + exe);
        throw new Exception("cannot find the interop example binary; set INTEROP_RUST_BIN");
    }
}
