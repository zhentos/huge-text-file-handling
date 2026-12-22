namespace Sorting.Core.Merge;

/// <summary>Phase 2: merges the sorted runs into the output, in several passes if there are too many of them.</summary>
internal sealed class RunMerger(SortOptions options, byte[] newLine, long memoryBytes)
{
    private const int MinReadBuffer = 64 << 10;
    private const int MaxReadBuffer = 4 << 20;
    private const int WriteBuffer = 4 << 20;

    public void Merge(List<string> runs, string outputPath, string tempDirectory, CancellationToken token)
    {
        int fanIn = (int)Math.Clamp(memoryBytes / MinReadBuffer, 2, Math.Max(options.MaxFanIn, 2));
        var queue = new Queue<string>(runs);

        for (int pass = 0; queue.Count > fanIn; pass++)
        {
            // Merge only as many as needed to get down to fanIn: less data is rewritten.
            int take = Math.Min(fanIn, queue.Count - fanIn + 1);
            var group = Enumerable.Range(0, take).Select(_ => queue.Dequeue()).ToList();
            string merged = Path.Combine(tempDirectory, $"merged-{pass:D6}");
            options.Log?.Invoke($"Intermediate merge of {group.Count} runs");

            MergeInto(group, merged, parallel: false, token);
            group.ForEach(File.Delete);
            queue.Enqueue(merged);
        }

        options.Log?.Invoke($"Final merge of {queue.Count} runs");
        MergeInto([.. queue], outputPath, parallel: true, token);
    }

    private void MergeInto(List<string> runs, string outputPath, bool parallel, CancellationToken token)
    {
        int bufferSize = (int)Math.Clamp(memoryBytes / Math.Max(runs.Count, 1), MinReadBuffer, MaxReadBuffer);
        int threads = parallel ? Math.Min(options.MergeThreads, runs.Count / 2) : 1;

        using var source = CreateTree(runs, bufferSize, threads);
        using var writer = new LineWriter(outputPath, newLine, WriteBuffer);

        for (long i = 0; source.MoveNext(); i++)
        {
            if ((i & 0xFFFF) == 0) token.ThrowIfCancellationRequested();
            writer.Write(source.Line);
        }
        writer.Complete();
    }

    private static LineSource CreateTree(List<string> runs, int bufferSize, int threads)
    {
        LineSource Open(IEnumerable<string> paths) =>
            new MergeLineSource(paths.Select(p => (LineSource)new FileLineSource(p, bufferSize)).ToList());

        if (threads <= 1) return Open(runs);

        var groups = Enumerable.Range(0, threads)
            .Select(g => runs.Where((_, i) => i % threads == g))
            .Select(g => (LineSource)new BackgroundLineSource(Open(g)))
            .ToList();
        return new MergeLineSource(groups);
    }
}
