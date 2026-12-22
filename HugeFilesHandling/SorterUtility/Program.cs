using System.Diagnostics;
using Sorting.Core;

const string Usage = """
    Usage: SorterUtility -in <file> [-out <file>] [options]
      -out <file>          result file (default: sortedfile.txt)
      -tmp <dir>           directory for temporary files (default: next to the result)
      -mem <size>          memory budget, e.g. 8GB (default: 60% of free RAM)
      -workers <n>         sorting threads
      -merge-threads <n>   merging threads
      -verify              check the result after sorting (reads both files once more)
    """;

string? input = null, temp = null;
string output = "sortedfile.txt";
long? memory = null;
int? workers = null, mergeThreads = null;
bool verify = false;

for (int i = 0; i < args.Length; i++)
{
    string name = args[i];
    if (name == "-verify") { verify = true; continue; }

    string? value = ++i < args.Length ? args[i] : null;
    bool ok = value is not null;
    switch (name)
    {
        case "-in": input = value; break;
        case "-out": output = value ?? output; break;
        case "-tmp": temp = value; break;
        case "-mem":
            long bytes = 0;
            ok = ok && ByteSize.TryParse(value!, out bytes);
            memory = bytes;
            break;
        case "-workers":
            ok = int.TryParse(value, out int w) && w > 0;
            workers = w;
            break;
        case "-merge-threads":
            ok = int.TryParse(value, out int m) && m > 0;
            mergeThreads = m;
            break;
        default: ok = false; break;
    }

    if (!ok)
    {
        Console.Error.WriteLine($"Error: bad argument '{name}'.\n{Usage}");
        return 2;
    }
}

if (input is null)
{
    Console.Error.WriteLine($"Error: -in is required.\n{Usage}");
    return 2;
}

var options = new SortOptions { InputPath = input, OutputPath = output, TempDirectory = temp, MemoryBytes = memory, Log = Console.WriteLine };
if (workers is { } workerCount) options = options with { Workers = workerCount };
if (mergeThreads is { } threadCount) options = options with { MergeThreads = threadCount };

using var cancellation = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cancellation.Cancel(); };

try
{
    var timer = Stopwatch.StartNew();
    var result = ExternalSorter.Sort(options, cancellation.Token);
    Console.WriteLine($"Sorted {result.Lines:N0} lines into '{Path.GetFullPath(output)}' in {timer.Elapsed:hh\\:mm\\:ss\\.fff}.");
    Console.WriteLine($"Peak memory: {Process.GetCurrentProcess().PeakWorkingSet64 >> 20:N0} MB.");

    if (!verify) return 0;
    if (Path.GetFullPath(input) == Path.GetFullPath(output))
    {
        Console.WriteLine("Verification skipped: the input was replaced by the result.");
        return 0;
    }

    var check = SortVerifier.Verify(input, output);
    Console.WriteLine($"{check.Message} Total time: {timer.Elapsed:hh\\:mm\\:ss\\.fff}.");
    return check.Success ? 0 : 1;
}
catch (OperationCanceledException)
{
    Console.Error.WriteLine("Cancelled. Temporary files have been removed.");
    return 130;
}
catch (Exception e) when (e is IOException or InvalidDataException or UnauthorizedAccessException)
{
    Console.Error.WriteLine($"Error: {e.Message}");
    return 1;
}
