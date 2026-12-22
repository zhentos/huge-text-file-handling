using System.Collections.Concurrent;

namespace Sorting.Core;

/// <summary>
/// Phase 1: one thread reads the input in large blocks, several workers parse, sort and save them.
/// Memory is bounded by a fixed pool of chunks which are reused for the whole file.
/// </summary>
internal sealed class RunGenerator(SortOptions options, InputFormat format, int chunkBytes, int recordCapacity)
{
    private const int WriteBufferBytes = 1 << 20;

    private sealed class Chunk(int bytes, int records)
    {
        public readonly byte[] Data = GC.AllocateUninitializedArray<byte>(bytes);
        public readonly LineRecord[] Records = GC.AllocateUninitializedArray<LineRecord>(records);
        public int Length;
        public long FileOffset;
        public int Index;
        public bool IsWholeInput;
    }

    /// <summary>
    /// Returns the sorted runs. If the whole input fits into one chunk it is written straight to
    /// <paramref name="singleRunPath"/> and no merge is needed.
    /// </summary>
    public (List<string> Runs, long Lines, bool Completed) Run(string tempDirectory, string singleRunPath, CancellationToken token)
    {
        using var failure = CancellationTokenSource.CreateLinkedTokenSource(token);
        using var free = new BlockingCollection<Chunk?>();
        using var filled = new BlockingCollection<Chunk>();
        var runs = new ConcurrentBag<(int Index, string Path)>();
        long lines = 0;
        bool completed = false;
        Exception? error = null;

        // Chunks are allocated lazily: a small file must not pay for the full pool.
        for (int i = 0; i <= options.Workers; i++) free.Add(null);

        var workers = Enumerable.Range(0, options.Workers).Select(_ => Task.Factory.StartNew(() =>
        {
            try
            {
                foreach (var chunk in filled.GetConsumingEnumerable(failure.Token))
                {
                    string path = chunk.IsWholeInput ? singleRunPath : Path.Combine(tempDirectory, $"run-{chunk.Index:D6}");
                    Interlocked.Add(ref lines, SortAndSave(chunk, path));
                    if (chunk.IsWholeInput) completed = true;
                    else runs.Add((chunk.Index, path));
                    free.Add(chunk);
                }
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                Interlocked.CompareExchange(ref error, e, null);
                failure.Cancel();
            }
        }, TaskCreationOptions.LongRunning)).ToArray();

        try
        {
            ReadChunks(free, filled, failure.Token);
        }
        catch (OperationCanceledException) when (error is not null)
        {
            // A worker failed; its exception is rethrown below.
        }
        catch
        {
            failure.Cancel();
            throw;
        }
        finally
        {
            filled.CompleteAdding();
            try { Task.WaitAll(workers); }
            catch (AggregateException e) when (e.InnerExceptions.All(x => x is OperationCanceledException)) { }
        }

        if (error is not null) System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(error);
        token.ThrowIfCancellationRequested();

        return (runs.OrderBy(r => r.Index).Select(r => r.Path).ToList(), lines, completed);
    }

    private void ReadChunks(BlockingCollection<Chunk?> free, BlockingCollection<Chunk> filled, CancellationToken token)
    {
        using var input = new FileStream(options.InputPath, FileMode.Open, FileAccess.Read, FileShare.Read,
            bufferSize: 1, FileOptions.SequentialScan);
        input.Position = format.BomLength;

        long remaining = input.Length - format.BomLength;
        // For small files there is no point in allocating full-size chunks.
        int size = (int)Math.Min(chunkBytes, remaining + 1);
        var carry = new byte[0];
        int carryLength = 0;
        long offset = format.BomLength;
        bool eof = false;

        for (int index = 0; !eof || carryLength > 0; index++)
        {
            var chunk = free.Take(token) ?? new Chunk(size, Math.Min(recordCapacity, size));

            carry.AsSpan(0, carryLength).CopyTo(chunk.Data);
            int length = carryLength;
            while (!eof && length < chunk.Data.Length)
            {
                int read = input.Read(chunk.Data, length, chunk.Data.Length - length);
                if (read == 0) eof = true;
                length += read;
            }

            int cut = FindCut(chunk, length, eof, offset);
            carryLength = length - cut;
            if (carryLength > carry.Length) carry = new byte[carryLength];
            chunk.Data.AsSpan(cut, carryLength).CopyTo(carry);

            chunk.Length = cut;
            chunk.FileOffset = offset;
            chunk.Index = index;
            chunk.IsWholeInput = index == 0 && eof && carryLength == 0;
            offset += cut;

            filled.Add(chunk, token);
        }
    }

    /// <summary>Cuts the chunk at a line boundary so that it also fits into the record array.</summary>
    private static int FindCut(Chunk chunk, int length, bool eof, long offset)
    {
        ReadOnlySpan<byte> data = chunk.Data.AsSpan(0, length);
        int cut = eof ? length : data.LastIndexOf((byte)'\n') + 1;
        if (cut == 0 && length > 0)
            throw new InvalidDataException($"The line at byte offset {offset} is longer than the chunk ({chunk.Data.Length} bytes). Increase the memory budget.");

        int capacity = chunk.Records.Length;
        int newLines = data[..cut].Count((byte)'\n');
        bool unterminatedTail = cut > 0 && data[cut - 1] != '\n';
        if (newLines + (unterminatedTail ? 1 : 0) <= capacity) return cut;

        int position = 0;
        for (int i = 0; i < capacity; i++) position += data[position..].IndexOf((byte)'\n') + 1;
        return position;
    }

    private long SortAndSave(Chunk chunk, string path)
    {
        var data = chunk.Data;
        var records = chunk.Records;
        int count = 0;

        for (int start = 0; start < chunk.Length;)
        {
            int newLine = data.AsSpan(start, chunk.Length - start).IndexOf((byte)'\n');
            int end = newLine < 0 ? chunk.Length : start + newLine;
            int length = end - start;
            if (length > 0 && data[end - 1] == '\r') length--;

            if (length > 0)
            {
                if (!LineRecord.TryParse(data, start, length, out records[count]))
                    throw Invalid(data.AsSpan(start, length), chunk.FileOffset + start);
                count++;
            }

            start = end + 1;
        }

        records.AsSpan(0, count).Sort(new RecordComparer(data));

        using var writer = new LineWriter(path, format.NewLine, WriteBufferBytes);
        for (int i = 0; i < count; i++) writer.Write(data.AsSpan(records[i].Start, records[i].Length));
        writer.Complete();
        return count;
    }

    internal static InvalidDataException Invalid(ReadOnlySpan<byte> line, long offset)
    {
        string text = System.Text.Encoding.UTF8.GetString(line[..Math.Min(line.Length, 80)]);
        return new InvalidDataException($"Invalid line at byte offset {offset}: \"{text}\". Expected \"<Number>. <String>\".");
    }
}
