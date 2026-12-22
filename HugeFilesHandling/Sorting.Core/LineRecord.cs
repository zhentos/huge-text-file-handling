namespace Sorting.Core;

/// <summary>
/// Parsed view of one "Number. String" line that lives inside some byte buffer.
/// No strings are ever allocated: sorting and merging work on the raw UTF-8 bytes.
/// </summary>
public struct LineRecord
{
    /// <summary>First 8 bytes of the case-folded text, big-endian, zero padded. Resolves most comparisons without touching the buffer.</summary>
    public ulong Prefix;
    public ulong Number;
    /// <summary>Position of the line in the buffer.</summary>
    public int Start;
    /// <summary>Length of the line without the line terminator.</summary>
    public int Length;
    /// <summary>Offset of the text part, relative to <see cref="Start"/>.</summary>
    public int TextOffset;

    public static bool TryParse(byte[] buffer, int start, int length, out LineRecord record)
    {
        record = default;
        ReadOnlySpan<byte> line = buffer.AsSpan(start, length);

        ulong number = 0;
        int i = 0;
        for (; i < line.Length; i++)
        {
            uint digit = (uint)(line[i] - '0');
            if (digit > 9) break;
            if (number > (ulong.MaxValue - digit) / 10) return false;
            number = number * 10 + digit;
        }

        if (i == 0 || i + 1 >= line.Length || line[i] != '.' || line[i + 1] != ' ') return false;

        record.Number = number;
        record.Start = start;
        record.Length = length;
        record.TextOffset = i + 2;
        record.Prefix = ReadPrefix(line[(i + 2)..]);
        return true;
    }

    private static ulong ReadPrefix(ReadOnlySpan<byte> text) => TextOrder.Prefix(text);

    /// <summary>
    /// Order: text (alphabetical by Unicode code point, ignoring case), then number.
    /// The raw line is the final tie breaker ("7. apple" vs "7. Apple"), so the output is deterministic.
    /// </summary>
    public static int Compare(in LineRecord a, byte[] aBuffer, in LineRecord b, byte[] bBuffer)
    {
        if (a.Prefix != b.Prefix) return a.Prefix < b.Prefix ? -1 : 1;

        var aText = new ReadOnlySpan<byte>(aBuffer, a.Start + a.TextOffset, a.Length - a.TextOffset);
        var bText = new ReadOnlySpan<byte>(bBuffer, b.Start + b.TextOffset, b.Length - b.TextOffset);
        int result = TextOrder.Compare(aText, bText);
        if (result != 0) return result;

        if (a.Number != b.Number) return a.Number < b.Number ? -1 : 1;

        return new ReadOnlySpan<byte>(aBuffer, a.Start, a.Length)
            .SequenceCompareTo(new ReadOnlySpan<byte>(bBuffer, b.Start, b.Length));
    }
}

/// <summary>Struct comparer, so that Array sorting is specialised by the JIT and avoids delegate calls.</summary>
internal readonly struct RecordComparer(byte[] buffer) : IComparer<LineRecord>
{
    public int Compare(LineRecord x, LineRecord y) => LineRecord.Compare(in x, buffer, in y, buffer);
}
