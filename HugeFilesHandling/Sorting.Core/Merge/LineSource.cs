namespace Sorting.Core.Merge;

/// <summary>A sorted stream of lines. The current line is <see cref="Current"/> inside <see cref="Buffer"/>.</summary>
internal abstract class LineSource : IDisposable
{
    public byte[] Buffer = [];
    public LineRecord Current;

    public ReadOnlySpan<byte> Line => Buffer.AsSpan(Current.Start, Current.Length);

    public abstract bool MoveNext();

    public virtual void Dispose() { }
}
