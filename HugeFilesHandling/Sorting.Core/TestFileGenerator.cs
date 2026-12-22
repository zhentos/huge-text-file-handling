using System.Text;

namespace Sorting.Core;

/// <summary>Creates test files. Blocks are generated on all cores and written in order.</summary>
public static class TestFileGenerator
{
    private const int BlockBytes = 4 << 20;
    private const int MaxNumber = 1_000_000;

    private static readonly string[] Words =
    [
        "Apple", "Banana", "Cherry", "Something", "yellow", "is", "the", "best", "Mango", "Orange", "green", "red",
        "sweet", "river", "cloud", "Audi", "Ford", "engine", "quick", "brown", "fox", "Zebra", "winter", "Ягода"
    ];

    /// <summary>Writes a file of roughly (at most) <paramref name="targetBytes"/> bytes. The same seed gives the same file.</summary>
    public static void Generate(string path, long targetBytes, int seed = 0, int distinctStrings = 10_000,
        CancellationToken token = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(distinctStrings, 1);
        var phrases = CreatePhrases(new Random(seed), distinctStrings);
        int longestLine = MaxNumber.ToString().Length + 3 + phrases.Max(p => p.Length);

        using var stream = new FileStream(path, FileMode.Create, FileAccess.Write, FileShare.None, bufferSize: 1);
        var pending = new Queue<Task<(byte[] Data, int Length)>>();
        long planned = 0;
        int block = 0;

        while (planned < targetBytes || pending.Count > 0)
        {
            token.ThrowIfCancellationRequested();

            while (planned < targetBytes && pending.Count < Environment.ProcessorCount)
            {
                int limit = (int)Math.Min(BlockBytes, targetBytes - planned);
                ulong blockSeed = ((ulong)(uint)seed << 32) | (uint)block++;
                planned += limit;
                pending.Enqueue(Task.Run(() => CreateBlock(phrases, blockSeed, limit, longestLine)));
            }

            var (data, length) = pending.Dequeue().GetAwaiter().GetResult();
            stream.Write(data, 0, length);
        }
    }

    private static byte[][] CreatePhrases(Random random, int count)
    {
        var phrases = new byte[count][];
        for (int i = 0; i < count; i++)
        {
            var words = Enumerable.Range(0, random.Next(1, 6)).Select(_ => Words[random.Next(Words.Length)]);
            phrases[i] = Encoding.UTF8.GetBytes(string.Join(' ', words));
        }
        return phrases;
    }

    private static (byte[], int) CreateBlock(byte[][] phrases, ulong seed, int limit, int longestLine)
    {
        var data = new byte[limit];
        int used = 0;
        ulong state = seed;

        while (true)
        {
            ulong random = SplitMix(ref state);
            var phrase = phrases[(int)((random >> 32) % (ulong)phrases.Length)];
            uint number = (uint)random % MaxNumber + 1;

            if (limit - used < longestLine &&
                limit - used < number.ToString().Length + 3 + phrase.Length) break;

            number.TryFormat(data.AsSpan(used), out int digits);
            used += digits;
            data[used++] = (byte)'.';
            data[used++] = (byte)' ';
            phrase.CopyTo(data, used);
            used += phrase.Length;
            data[used++] = (byte)'\n';
        }

        return (data, used);
    }

    private static ulong SplitMix(ref ulong state)
    {
        ulong z = state += 0x9E3779B97F4A7C15;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EB;
        return z ^ (z >> 31);
    }
}
