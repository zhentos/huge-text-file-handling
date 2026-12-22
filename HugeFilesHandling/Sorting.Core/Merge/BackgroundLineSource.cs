using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;

namespace Sorting.Core.Merge;

/// <summary>
/// Runs another source on its own thread and hands the lines over in batches.
/// This spreads the last merge across CPU cores while the output stays one sequential stream.
/// </summary>
internal sealed class BackgroundLineSource : LineSource
{
    private const int BatchBytes = 1 << 20;
    private const int BatchLines = 1 << 14;
    private const int BatchCount = 3;

    private sealed class Batch
    {
        public byte[] Data = GC.AllocateUninitializedArray<byte>(BatchBytes);
        public readonly LineRecord[] Records = new LineRecord[BatchLines];
        public int Count;
    }

    private readonly LineSource _inner;
    private readonly BlockingCollection<Batch> _free = new();
    private readonly BlockingCollection<Batch> _ready = new();
    private readonly CancellationTokenSource _stop = new();
    private readonly Task _producer;
    private Exception? _error;
    private Batch? _batch;
    private int _index;

    public BackgroundLineSource(LineSource inner)
    {
        _inner = inner;
        for (int i = 0; i < BatchCount; i++) _free.Add(new Batch());
        _producer = Task.Factory.StartNew(Produce, TaskCreationOptions.LongRunning);
    }

    private void Produce()
    {
        try
        {
            bool more = _inner.MoveNext();
            while (more)
            {
                var batch = _free.Take(_stop.Token);
                batch.Count = 0;
                int used = 0;

                while (more && batch.Count < BatchLines)
                {
                    int length = _inner.Current.Length;
                    if (used + length > batch.Data.Length)
                    {
                        if (batch.Count > 0) break;
                        batch.Data = new byte[length];
                    }

                    _inner.Line.CopyTo(batch.Data.AsSpan(used));
                    var record = _inner.Current;
                    record.Start = used;
                    batch.Records[batch.Count++] = record;
                    used += length;
                    more = _inner.MoveNext();
                }

                _ready.Add(batch);
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception e)
        {
            _error = e;
        }
        finally
        {
            _ready.CompleteAdding();
        }
    }

    public override bool MoveNext()
    {
        if (_batch is null || ++_index == _batch.Count)
        {
            if (_batch is not null) _free.Add(_batch);

            if (!_ready.TryTake(out _batch, Timeout.Infinite))
            {
                if (_error is not null) ExceptionDispatchInfo.Throw(_error);
                return false;
            }
            _index = 0;
            Buffer = _batch.Data;
        }

        Current = _batch.Records[_index];
        return true;
    }

    public override void Dispose()
    {
        _stop.Cancel();
        _producer.Wait();
        _inner.Dispose();
        _free.Dispose();
        _ready.Dispose();
        _stop.Dispose();
    }
}
