using System.IO.Hashing;
using Sorting.Core.Merge;

namespace Sorting.Core;

public sealed record VerificationResult(bool Success, long Lines, string Message);

/// <summary>
/// Checks a result of any size in constant memory: the output is ordered and holds exactly the same
/// multiset of lines as the input (equal line count and equal sum of line hashes).
/// </summary>
public static class SortVerifier
{
    private const int BufferSize = 4 << 20;

    public static VerificationResult Verify(string inputPath, string outputPath)
    {
        var inputTask = Task.Run(() => Scan(inputPath, checkOrder: false));
        var output = Scan(outputPath, checkOrder: true);
        var input = inputTask.GetAwaiter().GetResult();

        if (output.UnorderedLine is { } line)
            return new(false, output.Lines, $"Output is not sorted at line {line:N0}.");
        if (input.Lines != output.Lines)
            return new(false, output.Lines, $"Line count differs: input {input.Lines:N0}, output {output.Lines:N0}.");
        if (input.Hash != output.Hash)
            return new(false, output.Lines, "Output lines are not the same as input lines.");

        return new(true, output.Lines, $"OK: {output.Lines:N0} lines, sorted, same content as the input.");
    }

    private static (long Lines, UInt128 Hash, long? UnorderedLine) Scan(string path, bool checkOrder)
    {
        using var source = new FileLineSource(path, BufferSize, InputFormat.Detect(path).BomLength);
        long lines = 0;
        UInt128 hash = 0;
        long? unordered = null;
        var previous = new byte[256];
        LineRecord previousRecord = default;

        while (source.MoveNext())
        {
            lines++;
            hash += XxHash128.HashToUInt128(source.Line);
            if (!checkOrder) continue;

            if (lines > 1 && unordered is null &&
                LineRecord.Compare(in previousRecord, previous, in source.Current, source.Buffer) > 0)
                unordered = lines;

            if (source.Current.Length > previous.Length) previous = new byte[source.Current.Length * 2];
            source.Line.CopyTo(previous);
            previousRecord = source.Current;
            previousRecord.Start = 0;
        }

        return (lines, hash, unordered);
    }
}
