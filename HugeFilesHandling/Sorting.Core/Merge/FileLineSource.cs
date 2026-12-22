namespace Sorting.Core.Merge;

/// <summary>Reads lines of a file through its own large buffer.</summary>
internal sealed class FileLineSource : LineSource
{
    private readonly FileStream _stream;
    private int _position;
    private int _length;
    private long _bufferOffset;
    private bool _eof;

    public FileLineSource(string path, int bufferSize, int skipBytes = 0)
    {
        _stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, bufferSize: 1, FileOptions.SequentialScan);
        _stream.Position = skipBytes;
        _bufferOffset = skipBytes;
        Buffer = GC.AllocateUninitializedArray<byte>(bufferSize);
    }

    public override bool MoveNext()
    {
        while (true)
        {
            int newLine = Buffer.AsSpan(_position, _length - _position).IndexOf((byte)'\n');
            if (newLine < 0 && !_eof)
            {
                Refill();
                continue;
            }
            if (newLine < 0 && _position == _length) return false;

            int start = _position;
            int end = newLine < 0 ? _length : start + newLine;
            _position = newLine < 0 ? _length : end + 1;

            int length = end - start;
            if (length > 0 && Buffer[end - 1] == '\r') length--;
            if (length == 0) continue;

            if (!LineRecord.TryParse(Buffer, start, length, out Current))
                throw RunGenerator.Invalid(Buffer.AsSpan(start, length), _bufferOffset + start);
            return true;
        }
    }

    private void Refill()
    {
        int tail = _length - _position;
        _bufferOffset += _position;

        if (tail == Buffer.Length)
        {
            var bigger = GC.AllocateUninitializedArray<byte>(checked(Buffer.Length * 2));
            Buffer.AsSpan(_position, tail).CopyTo(bigger);
            Buffer = bigger;
        }
        else
        {
            Buffer.AsSpan(_position, tail).CopyTo(Buffer);
        }

        _position = 0;
        int read = _stream.Read(Buffer, tail, Buffer.Length - tail);
        _length = tail + read;
        _eof = read == 0;
    }

    public override void Dispose() => _stream.Dispose();
}
