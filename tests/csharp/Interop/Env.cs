namespace Interop;

static class Env
{
    // the `interop` example binary: INTEROP_RUST_BIN, or target/debug/examples/interop of this repository
    public static string RustBin { get; } = FindRustBin();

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
