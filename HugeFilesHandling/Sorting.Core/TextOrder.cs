using System.Buffers;
using System.Text;

namespace Sorting.Core;

/// <summary>
/// Case-insensitive order of UTF-8 text without creating strings: every character is converted
/// to upper case and compared by code point. Bytes that are not valid UTF-8 go after all characters.
/// </summary>
internal static class TextOrder
{
    private const int InvalidByte = 0x110000;

    public static int Compare(ReadOnlySpan<byte> a, ReadOnlySpan<byte> b)
    {
        // Identical bytes need no decoding, which makes repeated strings cheap.
        int same = a.CommonPrefixLength(b);
        if (same == a.Length && same == b.Length) return 0;

        // Step back to the start of the character that differs.
        while (same > 0 && (IsContinuation(a, same) || IsContinuation(b, same))) same--;

        int i = same, j = same;
        while (i < a.Length && j < b.Length)
        {
            int x = Next(a, ref i);
            int y = Next(b, ref j);
            if (x != y) return x < y ? -1 : 1;
        }

        return (i < a.Length).CompareTo(j < b.Length);
    }

    /// <summary>First 8 bytes of the upper-cased text, so that comparing prefixes agrees with <see cref="Compare"/>.</summary>
    public static ulong Prefix(ReadOnlySpan<byte> text)
    {
        ulong prefix = 0;
        int shift = 56;
        Span<byte> encoded = stackalloc byte[4];

        for (int i = 0; i < text.Length && shift >= 0;)
        {
            int c = Next(text, ref i);
            int length = 1;
            if (c < 0x80)
            {
                encoded[0] = (byte)c;
            }
            else if (c >= InvalidByte)
            {
                // 0xF5 never occurs in UTF-8 and is greater than any leading byte.
                encoded[0] = 0xF5;
                encoded[1] = (byte)(c - InvalidByte);
                length = 2;
            }
            else
            {
                length = new Rune(c).EncodeToUtf8(encoded);
            }

            for (int k = 0; k < length && shift >= 0; k++, shift -= 8) prefix |= (ulong)encoded[k] << shift;
        }

        return prefix;
    }

    private static bool IsContinuation(ReadOnlySpan<byte> text, int index) =>
        index < text.Length && (text[index] & 0xC0) == 0x80;

    private static int Next(ReadOnlySpan<byte> text, ref int index)
    {
        byte first = text[index];
        if (first < 0x80)
        {
            index++;
            return (uint)(first - 'a') <= 'z' - 'a' ? first - 32 : first;
        }

        if (Rune.DecodeFromUtf8(text[index..], out Rune rune, out int consumed) == OperationStatus.Done)
        {
            index += consumed;
            return Rune.ToUpperInvariant(rune).Value;
        }

        index++;
        return InvalidByte + first;
    }
}
