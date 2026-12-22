using System.Diagnostics;
using System.Runtime.CompilerServices;
using Sorting.Core.Merge;

namespace Sorting.Core;

/// <summary>External merge sort for files that do not fit into memory.</summary>
public static class ExternalSorter
{
    private const int MaxChunkBytes = 256 << 20;
    private const int MinChunkBytes = 64 << 10;

    public static SortResult Sort(SortOptions options, CancellationToken token = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(options.Workers, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(options.MergeThreads, 1);

        string input = Path.GetFullPath(options.InputPath);
        string output = Path.GetFullPath(options.OutputPath);
        if (!File.Exists(input)) throw new FileNotFoundException($"Input file '{input}' does not exist.", input);

        string outputDirectory = Path.GetDirectoryName(output)!;
        if (!Directory.Exists(outputDirectory)) throw new DirectoryNotFoundException($"Output directory '{outputDirectory}' does not exist.");

        string tempRoot = Path.GetFullPath(options.TempDirectory ?? outputDirectory);
        Directory.CreateDirectory(tempRoot);

        var format = InputFormat.Detect(input);
        long inputBytes = new FileInfo(input).Length;
        long memory = options.MemoryBytes ?? DefaultMemory();
        var (chunkBytes, records) = PlanChunks(options, format, memory);
        CheckFreeSpace(inputBytes, chunkBytes, tempRoot, outputDirectory);

        options.Log?.Invoke($"Input: {inputBytes:N0} bytes. Memory budget: {memory >> 20:N0} MB. " +
                            $"Chunk: {chunkBytes >> 10:N0} KB x {options.Workers} workers.");

        string tempDirectory = Path.Combine(tempRoot, $".sort-{Guid.NewGuid():N}");
        // The result appears under its final name only when complete; a failure never damages an existing file.
        string partial = $"{output}.partial-{Guid.NewGuid():N}";
        Directory.CreateDirectory(tempDirectory);

        try
        {
            var timer = Stopwatch.StartNew();
            var (runs, lines, completed) = GenerateRuns(options, format, chunkBytes, records, tempDirectory, partial, token);
            var splitTime = timer.Elapsed;
            options.Log?.Invoke($"Split phase: {lines:N0} lines, {Math.Max(runs.Count, completed ? 1 : 0)} run(s) in {splitTime:hh\\:mm\\:ss\\.f}");

            timer.Restart();
            if (!completed)
            {
                GC.Collect(); // Chunk buffers are dead now; release them before allocating merge buffers.
                new RunMerger(options, format.NewLine, memory / 2).Merge(runs, partial, tempDirectory, token);
                options.Log?.Invoke($"Merge phase: {timer.Elapsed:hh\\:mm\\:ss\\.f}");
            }

            File.Move(partial, output, overwrite: true);
            return new SortResult(lines, new FileInfo(output).Length, Math.Max(runs.Count, completed ? 1 : 0), splitTime, timer.Elapsed);
        }
        finally
        {
            File.Delete(partial);
            Directory.Delete(tempDirectory, recursive: true);
        }
    }

    // Separate non-inlined method, so that the chunk buffers are unreachable after it returns.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (List<string> Runs, long Lines, bool Completed) GenerateRuns(SortOptions options, InputFormat format,
        int chunkBytes, int records, string tempDirectory, string singleRunPath, CancellationToken token) =>
        new RunGenerator(options, format, chunkBytes, records).Run(tempDirectory, singleRunPath, token);

    private static long DefaultMemory()
    {
        GC.Collect(); // Memory statistics are filled in by a collection.
        var info = GC.GetGCMemoryInfo();
        long free = info.TotalAvailableMemoryBytes - info.MemoryLoadBytes;
        return Math.Max((long)(free * 0.6), 256L << 20);
    }

    private static (int ChunkBytes, int Records) PlanChunks(SortOptions options, InputFormat format, long memory)
    {
        // Every line costs its bytes plus one record (with 10% headroom for shorter lines further in the file).
        double recordsPerByte = 1.1 / format.AverageLineBytes;
        double costPerByte = 1 + recordsPerByte * Unsafe.SizeOf<LineRecord>();
        long chunk = options.ChunkBytes
                     ?? (long)Math.Clamp(memory / (options.Workers + 1) / costPerByte, MinChunkBytes, MaxChunkBytes);
        int records = (int)Math.Max(chunk * recordsPerByte, 16);
        return ((int)chunk, records);
    }

    private static void CheckFreeSpace(long inputBytes, int chunkBytes, string tempRoot, string outputDirectory)
    {
        bool needsRuns = inputBytes > chunkBytes;
        var required = new Dictionary<string, long>(StringComparer.OrdinalIgnoreCase);
        void Require(string directory, long bytes)
        {
            string root = Path.GetPathRoot(directory)!;
            required[root] = required.GetValueOrDefault(root) + bytes;
        }

        Require(outputDirectory, inputBytes);
        if (needsRuns) Require(tempRoot, inputBytes);

        foreach (var (root, bytes) in required)
        {
            long available;
            try { available = new DriveInfo(root).AvailableFreeSpace; }
            catch (ArgumentException) { continue; } // Network shares cannot be queried this way.

            if (available < bytes)
                throw new IOException($"Not enough space on {root}: about {bytes:N0} bytes needed, {available:N0} available. Use -tmp to put temporary files elsewhere.");
        }
    }
}
