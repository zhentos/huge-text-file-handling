using System.Globalization;

namespace Sorting.Core;

public static class ByteSize
{
    /// <summary>Parses "500", "64KB", "1.5GB" (binary units).</summary>
    public static bool TryParse(string text, out long bytes)
    {
        bytes = 0;
        text = text.Trim().ToUpperInvariant().TrimEnd('B');
        if (text.Length == 0) return false;

        int shift = "KMGT".IndexOf(text[^1]) is var unit and >= 0 ? (unit + 1) * 10 : 0;
        if (shift > 0) text = text[..^1];

        if (!double.TryParse(text, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out var value)) return false;
        double result = value * (1L << shift);
        if (!(result >= 1 && result < long.MaxValue)) return false;

        bytes = (long)result;
        return true;
    }
}
