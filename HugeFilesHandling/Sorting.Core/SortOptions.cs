namespace Sorting.Core;

public sealed record SortOptions
{
    public required string InputPath { get; init; }
    public required string OutputPath { get; init; }

    /// <summary>Where sorted runs are stored. Defaults to the output directory.</summary>
    public string? TempDirectory { get; init; }

    /// <summary>Approximate memory budget for buffers. Null means 60% of the currently free RAM.</summary>
    public long? MemoryBytes { get; init; }

    /// <summary>Threads that sort chunks.</summary>
    public int Workers { get; init; } = Math.Min(Environment.ProcessorCount, 8);

    /// <summary>Threads that pre-merge groups of runs during the last merge. 1 disables it.</summary>
    public int MergeThreads { get; init; } = Math.Clamp(Environment.ProcessorCount - 1, 1, 8);

    /// <summary>Overrides the automatically chosen chunk size.</summary>
    public int? ChunkBytes { get; init; }

    /// <summary>Maximum number of runs merged in one pass.</summary>
    public int MaxFanIn { get; init; } = 1024;

    public Action<string>? Log { get; init; }
}

public sealed record SortResult(long Lines, long OutputBytes, int Runs, TimeSpan SplitTime, TimeSpan MergeTime);
