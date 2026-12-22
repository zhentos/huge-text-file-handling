using System.Text;
using Sorting.Core;
using Xunit;

namespace Sorting.Tests;

public sealed class SorterTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("sort-tests-").FullName;

    private string In => Path.Combine(_directory, "in.txt");
    private string Out => Path.Combine(_directory, "out.txt");

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    private SortOptions Options => new() { InputPath = In, OutputPath = Out, MemoryBytes = 64 << 20 };

    private string SortText(string content, SortOptions? options = null)
    {
        File.WriteAllBytes(In, Encoding.UTF8.GetBytes(content));
        ExternalSorter.Sort(options ?? Options);
        return Encoding.UTF8.GetString(File.ReadAllBytes(Out));
    }

    [Fact]
    public void SortsExampleFromTheTask()
    {
        var result = SortText("415. Apple\n30432. Something something something\n1. Apple\n32. Cherry is the best\n2. Banana is yellow\n");
        Assert.Equal("1. Apple\n415. Apple\n2. Banana is yellow\n32. Cherry is the best\n30432. Something something something\n", result);
    }

    [Theory]
    [InlineData(64, 1024, 1)]  // many runs, single pass, single thread
    [InlineData(64, 1024, 4)]  // parallel final merge
    [InlineData(200, 3, 4)]    // several merge passes
    [InlineData(1 << 20, 16, 4)] // everything fits into one chunk
    public void MatchesInMemorySort(int chunkBytes, int fanIn, int mergeThreads)
    {
        var random = new Random(42);
        // Shared prefixes longer than 8 bytes, non-ASCII, empty text and embedded ". " are all covered.
        string[] texts = ["", "a", "ab", "Apple", "apple", "Something long A", "Something long B", "Something", "Ягода", "ЯГОДА", "ягодка", "😀", "x. y", "a\0", "Zebra", "banana", "_x", "ſ", "Something LONG a"];
        var lines = Enumerable.Range(0, 3000)
            .Select(_ => $"{random.Next(0, 50)}. {texts[random.Next(texts.Length)]}")
            .ToList();

        var result = SortText(string.Join('\n', lines),
            Options with { ChunkBytes = chunkBytes, MaxFanIn = fanIn, MergeThreads = mergeThreads });

        var bytes = Comparer<byte[]>.Create((a, b) => a.AsSpan().SequenceCompareTo(b));
        var expected = lines
            .OrderBy(l => Encoding.UTF8.GetBytes(UpperCase(l[(l.IndexOf(' ') + 1)..])), bytes)
            .ThenBy(l => ulong.Parse(l[..l.IndexOf('.')]))
            .ThenBy(l => Encoding.UTF8.GetBytes(l), bytes);
        Assert.Equal(string.Concat(expected.Select(l => l + "\n")), result);
        Assert.True(SortVerifier.Verify(In, Out).Success);
    }

    private static string UpperCase(string text) =>
        string.Concat(text.EnumerateRunes().Select(r => Rune.ToUpperInvariant(r).ToString()));

    [Fact]
    public void SortsAlphabeticallyIgnoringCase()
    {
        // "Apple" and "apple" are the same string, so the number decides between them.
        Assert.Equal("5. apple\n9. Apple\n3. banana\n1. Zebra\n2. ягода\n4. ЯГОДА\n",
            SortText("4. ЯГОДА\n1. Zebra\n9. Apple\n3. banana\n5. apple\n2. ягода\n"));
    }

    [Fact]
    public void OrdersBytesThatAreNotUtf8()
    {
        // Windows-1251 bytes: they must stay ordered by value, after valid characters.
        File.WriteAllBytes(In, [.. "1. "u8, 0xE1, 10, .. "2. "u8, 0xE0, 10, .. "3. z\n"u8]);
        ExternalSorter.Sort(Options with { ChunkBytes = 8 });
        Assert.Equal((byte[])[.. "3. z\n2. "u8, 0xE0, 10, .. "1. "u8, 0xE1, 10], File.ReadAllBytes(Out));
    }

    [Fact]
    public void KeepsCrLfAndDropsBomAndEmptyLines()
    {
        Assert.Equal("1. a\r\n2. b\r\n", SortText("\uFEFF2. b\r\n\r\n1. a"));
    }

    [Fact]
    public void HandlesEmptyInput() => Assert.Equal("", SortText(""));

    [Fact]
    public void HandlesLinesLongerThanMergeBuffers()
    {
        string big = new('z', 200_000);
        Assert.Equal($"1. a\n2. {big}\n3. {big}\n",
            SortText($"3. {big}\n1. a\n2. {big}\n", Options with { ChunkBytes = 300_000, MemoryBytes = 1 << 17 }));
    }

    [Theory]
    [InlineData("bad line")]
    [InlineData("1.NoSpace")]
    [InlineData(". text")]
    [InlineData("99999999999999999999999. too big")]
    public void InvalidLineFailsWithoutTouchingExistingOutput(string bad)
    {
        File.WriteAllText(Out, "precious");
        var lines = string.Concat(Enumerable.Range(0, 500).Select(i => $"{i}. text\n"));

        Assert.Throws<InvalidDataException>(() => SortText(lines + bad + "\n" + lines, Options with { ChunkBytes = 128 }));

        Assert.Equal("precious", File.ReadAllText(Out));
        Assert.Equal(2, Directory.GetFileSystemEntries(_directory).Length); // no temporary leftovers
    }

    [Fact]
    public void CanSortInPlace()
    {
        File.WriteAllText(In, "2. b\n1. a\n");
        ExternalSorter.Sort(Options with { OutputPath = In });
        Assert.Equal("1. a\n2. b\n", File.ReadAllText(In));
    }

    [Theory]
    [InlineData("2. b\n1. a\n")] // wrong order
    [InlineData("1. a\n")]       // lost line
    [InlineData("1. a\n2. c\n")] // changed line
    public void VerifierDetectsBrokenOutput(string output)
    {
        File.WriteAllText(In, "1. a\n2. b\n");
        File.WriteAllText(Out, output);
        Assert.False(SortVerifier.Verify(In, Out).Success);
    }

    [Fact]
    public void GeneratorHonoursSizeAndSeed()
    {
        TestFileGenerator.Generate(In, 10 << 20, seed: 7);
        TestFileGenerator.Generate(Out, 10 << 20, seed: 7);

        Assert.InRange(new FileInfo(In).Length, (10 << 20) - 1000, 10 << 20);
        Assert.Equal(File.ReadAllBytes(In), File.ReadAllBytes(Out));

        ExternalSorter.Sort(Options with { ChunkBytes = 1 << 20 });
        Assert.True(SortVerifier.Verify(In, Out).Success);
    }
}
