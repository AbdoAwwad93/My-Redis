namespace My_Redis;

public readonly record struct SortedSetEntry(double Score, string Member);

public sealed class SortedSetValue
{
    private const int MaximumLevel = 32;
    private const double LevelProbability = 0.25;

    private readonly Dictionary<string, SkipListNode> _nodesByMember = new(StringComparer.Ordinal);
    private readonly SkipListNode _head = new(MaximumLevel, default);
    private int _level = 1;

    public int Count { get; private set; }

    public (bool WasAdded, bool WasChanged) AddOrUpdate(string member, double score)
    {
        if (_nodesByMember.TryGetValue(member, out var existingNode))
        {
            if (existingNode.Entry.Score.Equals(score))
                return (false, false);

            RemoveNode(existingNode);
            Insert(new SortedSetEntry(score, member));
            return (false, true);
        }

        Insert(new SortedSetEntry(score, member));
        return (true, true);
    }

    public int? GetRank(string member)
    {
        if (!_nodesByMember.TryGetValue(member, out var targetNode))
            return null;

        var traversed = 0;
        var current = _head;
        for (var level = _level - 1; level >= 0; level--)
        {
            while (current.Forward[level] is { } next && Compare(next.Entry, targetNode.Entry) <= 0)
            {
                traversed += current.Span[level];
                current = next;
                if (ReferenceEquals(current, targetNode))
                    return traversed - 1;
            }
        }

        return null;
    }

    public double? GetScore(string member) =>
        _nodesByMember.TryGetValue(member, out var node) ? node.Entry.Score : null;

    public bool RemoveMember(string member)
    {
        if (!_nodesByMember.TryGetValue(member, out var node))
            return false;

        RemoveNode(node);
        return true;
    }

    public SortedSetEntry[] GetRange(long start, long stop)
    {
        var count = (long)Count;
        if (start < 0)
            start = count + start;
        if (stop < 0)
            stop = count + stop;

        if (start < 0)
            start = 0;
        if (start >= count || start > stop)
            return Array.Empty<SortedSetEntry>();
        if (stop >= count)
            stop = count - 1;

        var result = new SortedSetEntry[(int)(stop - start + 1)];
        var targetRank = start + 1;
        var traversed = 0L;
        var current = _head;

        for (var level = _level - 1; level >= 0; level--)
        {
            while (current.Forward[level] is { } next &&
                   traversed + current.Span[level] <= targetRank)
            {
                traversed += current.Span[level];
                current = next;
            }
        }

        for (var index = 0; index < result.Length; index++)
        {
            result[index] = current.Entry;
            current = current.Forward[0]!;
        }

        return result;
    }

    public SortedSetEntry[] GetMembersInScoreOrder() =>
        GetRange(0, Count - 1);

    private void Insert(SortedSetEntry entry)
    {
        var predecessors = new SkipListNode[MaximumLevel];
        var ranks = new int[MaximumLevel];
        var current = _head;

        for (var level = _level - 1; level >= 0; level--)
        {
            ranks[level] = level == _level - 1 ? 0 : ranks[level + 1];
            while (current.Forward[level] is { } next && Compare(next.Entry, entry) < 0)
            {
                ranks[level] += current.Span[level];
                current = next;
            }

            predecessors[level] = current;
        }

        var nodeLevel = RandomLevel();
        if (nodeLevel > _level)
        {
            for (var level = _level; level < nodeLevel; level++)
            {
                ranks[level] = 0;
                predecessors[level] = _head;
                _head.Span[level] = Count;
            }

            _level = nodeLevel;
        }

        var insertedNode = new SkipListNode(nodeLevel, entry);
        for (var level = 0; level < nodeLevel; level++)
        {
            insertedNode.Forward[level] = predecessors[level].Forward[level];
            predecessors[level].Forward[level] = insertedNode;
            insertedNode.Span[level] = predecessors[level].Span[level] - (ranks[0] - ranks[level]);
            predecessors[level].Span[level] = ranks[0] - ranks[level] + 1;
        }

        for (var level = nodeLevel; level < _level; level++)
            predecessors[level].Span[level]++;

        _nodesByMember.Add(entry.Member, insertedNode);
        Count++;
    }

    private void RemoveNode(SkipListNode node)
    {
        var predecessors = new SkipListNode[MaximumLevel];
        var current = _head;

        for (var level = _level - 1; level >= 0; level--)
        {
            while (current.Forward[level] is { } next && Compare(next.Entry, node.Entry) < 0)
                current = next;
            predecessors[level] = current;
        }

        for (var level = 0; level < _level; level++)
        {
            if (ReferenceEquals(predecessors[level].Forward[level], node))
            {
                predecessors[level].Span[level] += node.Span[level] - 1;
                predecessors[level].Forward[level] = node.Forward[level];
            }
            else
            {
                predecessors[level].Span[level]--;
            }
        }

        while (_level > 1 && _head.Forward[_level - 1] is null)
            _level--;

        _nodesByMember.Remove(node.Entry.Member);
        Count--;
    }

    private static int RandomLevel()
    {
        var level = 1;
        while (level < MaximumLevel && Random.Shared.NextDouble() < LevelProbability)
            level++;
        return level;
    }

    private static int Compare(SortedSetEntry left, SortedSetEntry right)
    {
        var scoreComparison = left.Score.CompareTo(right.Score);
        return scoreComparison != 0
            ? scoreComparison
            : StringComparer.Ordinal.Compare(left.Member, right.Member);
    }

    private sealed class SkipListNode(int level, SortedSetEntry entry)
    {
        public SortedSetEntry Entry { get; } = entry;
        public SkipListNode?[] Forward { get; } = new SkipListNode[level];
        public int[] Span { get; } = new int[level];
    }
}
