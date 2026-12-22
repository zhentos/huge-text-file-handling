namespace Sorting.Core;

/// <summary>Buffered writer of raw lines.</summary>
internal sealed class LineWriter : IDisposable
{
    private readonly FileStream _stream;
    private readonly byte[] _newLine;
    private readonly byte[] _buffer;
    private int _used;

    public long Lines { get; private set; }
    public long Bytes { get; private set; }

    public LineWriter(string path, byte[] newLine, int bufferSize)
    {
        _stream = new FileStream(path, FileMode.CreateNew, FileAccess.Write, FileShare.None, bufferSize: 1);
        _newLine = newLine;
        _buffer = new byte[bufferSize];
    }

    public void Write(ReadOnlySpan<byte> line)
    {
        int size = line.Length + _newLine.Length;
        if (_used + size > _buffer.Length) Flush();

        if (size > _buffer.Length)
        {
            _stream.Write(line);
            _stream.Write(_newLine);
        }
        else
        {
            line.CopyTo(_buffer.AsSpan(_used));
            _newLine.CopyTo(_buffer.AsSpan(_used + line.Length));
            _used += size;
        }

        Lines++;
        Bytes += size;
    }

    /// <summary>Must be called on success. Dispose alone does not flush, so that a failure is not hidden by a second one.</summary>
    public void Complete() => Flush();

    private void Flush()
    {
        _stream.Write(_buffer, 0, _used);
        _used = 0;
    }

    public void Dispose() => _stream.Dispose();
}
