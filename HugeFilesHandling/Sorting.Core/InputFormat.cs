namespace Sorting.Core;

/// <summary>What we learn from the beginning of the input file.</summary>
internal sealed record InputFormat(int BomLength, byte[] NewLine, int AverageLineBytes)
{
    private const int SampleBytes = 1 << 20;
    private static ReadOnlySpan<byte> Utf8Bom => [0xEF, 0xBB, 0xBF];

    public static InputFormat Detect(string path)
    {
        using var stream = File.OpenRead(path);
        var sample = new byte[SampleBytes];
        int length = stream.ReadAtLeast(sample, sample.Length, throwOnEndOfStream: false);
        ReadOnlySpan<byte> data = sample.AsSpan(0, length);

        int bom = data.StartsWith(Utf8Bom) ? Utf8Bom.Length : 0;
        int firstNewLine = data.IndexOf((byte)'\n');
        bool crlf = firstNewLine > 0 && data[firstNewLine - 1] == '\r';
        int lines = data.Count((byte)'\n');
        int average = lines == 0 ? Math.Max(length, 1) : Math.Max(length / lines, 1);

        return new InputFormat(bom, crlf ? "\r\n"u8.ToArray() : "\n"u8.ToArray(), average);
    }
}
