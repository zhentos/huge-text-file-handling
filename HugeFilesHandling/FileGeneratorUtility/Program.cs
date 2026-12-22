using System.Diagnostics;
using Sorting.Core;

const string Usage = """
    Usage: FileGeneratorUtility -f <name> -size <size> [-p <dir>] [-seed <n>] [-strings <n>]
      -size <size>    approximate file size, e.g. 500MB or 100GB
      -strings <n>    number of distinct String parts to draw from (default: 10000)
    Example: FileGeneratorUtility -f testfile.txt -size 1GB -p D:\Temp
    """;

string? name = null;
string directory = Environment.CurrentDirectory;
long size = 0;
int seed = 0, strings = 10_000;

for (int i = 0; i < args.Length; i += 2)
{
    string? value = i + 1 < args.Length ? args[i + 1] : null;
    bool ok = value is not null;
    switch (args[i])
    {
        case "-f": name = value; break;
        case "-p": directory = value ?? directory; break;
        case "-size": ok = ok && ByteSize.TryParse(value!, out size); break;
        case "-seed": ok = int.TryParse(value, out seed); break;
        case "-strings": ok = int.TryParse(value, out strings) && strings is > 0 and <= 1_000_000; break;
        default: ok = false; break;
    }

    if (!ok)
    {
        Console.Error.WriteLine($"Error: bad argument '{args[i]}'.\n{Usage}");
        return 2;
    }
}

if (string.IsNullOrEmpty(name) || size <= 0)
{
    Console.Error.WriteLine(Usage);
    return 2;
}

try
{
    string path = Path.GetFullPath(Path.Combine(directory, name));
    var timer = Stopwatch.StartNew();
    TestFileGenerator.Generate(path, size, seed, strings);
    Console.WriteLine($"Created '{path}': {new FileInfo(path).Length:N0} bytes in {timer.Elapsed:hh\\:mm\\:ss\\.fff}.");
    return 0;
}
catch (Exception e) when (e is IOException or UnauthorizedAccessException)
{
    Console.Error.WriteLine($"Error: {e.Message}");
    return 1;
}
