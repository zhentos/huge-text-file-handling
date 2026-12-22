namespace Sorting.Core.Merge;

/// <summary>
/// K-way merge on a tournament (loser) tree: log2(K) comparisons per line,
/// about half of what a binary heap needs.
/// </summary>
internal sealed class MergeLineSource : LineSource
{
    private readonly LineSource[] _sources;
    private readonly bool[] _alive;
    private readonly int[] _tree; // [0] is the winner, [1..K) are the losers of the internal matches.
    private bool _started;

    public MergeLineSource(IReadOnlyList<LineSource> sources)
    {
        _sources = [.. sources];
        _alive = new bool[_sources.Length];
        _tree = new int[Math.Max(_sources.Length, 1)];
    }

    public override bool MoveNext()
    {
        if (_sources.Length == 0) return false;

        if (!_started)
        {
            _started = true;
            for (int i = 0; i < _sources.Length; i++) _alive[i] = _sources[i].MoveNext();
            _tree[0] = Build(1);
        }
        else
        {
            int winner = _tree[0];
            _alive[winner] = _sources[winner].MoveNext();

            // Replay only the matches on the path from the winner's leaf to the root.
            for (int node = (winner + _sources.Length) / 2; node > 0; node /= 2)
            {
                if (Beats(_tree[node], winner)) (winner, _tree[node]) = (_tree[node], winner);
            }
            _tree[0] = winner;
        }

        int best = _tree[0];
        if (!_alive[best]) return false;

        Buffer = _sources[best].Buffer;
        Current = _sources[best].Current;
        return true;
    }

    private int Build(int node)
    {
        if (node >= _sources.Length) return node - _sources.Length;

        int left = Build(2 * node);
        int right = Build(2 * node + 1);
        bool leftWins = Beats(left, right);
        _tree[node] = leftWins ? right : left;
        return leftWins ? left : right;
    }

    private bool Beats(int a, int b)
    {
        if (!_alive[a]) return false;
        if (!_alive[b]) return true;
        return LineRecord.Compare(in _sources[a].Current, _sources[a].Buffer, in _sources[b].Current, _sources[b].Buffer) <= 0;
    }

    public override void Dispose()
    {
        foreach (var source in _sources) source.Dispose();
    }
}
