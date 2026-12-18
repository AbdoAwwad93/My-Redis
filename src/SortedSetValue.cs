namespace My_Redis;

public readonly record struct SortedSetEntry(double Score, string Member);

public sealed class SortedSetValue
{
    private readonly Dictionary<string, double> _scoresByMember = new(StringComparer.Ordinal);
    private readonly SortedSet<SortedSetEntry> _membersByScore = new(SortedSetEntryComparer.Instance);

    public (bool WasAdded, bool WasChanged) AddOrUpdate(string member, double score)
    {
        if (!_scoresByMember.TryGetValue(member, out var currentScore))
        {
            _scoresByMember.Add(member, score);
            _membersByScore.Add(new SortedSetEntry(score, member));
            return (true, true);
        }

        if (currentScore.Equals(score))
            return (false, false);

        _membersByScore.Remove(new SortedSetEntry(currentScore, member));
        _scoresByMember[member] = score;
        _membersByScore.Add(new SortedSetEntry(score, member));
        return (false, true);
    }

    public SortedSetEntry[] GetMembersInScoreOrder() => _membersByScore.ToArray();
    public int? GetRank(string member)
    {
        if (!_scoresByMember.ContainsKey(member))
            return null;

        var rank = 0;
        foreach (var entry in _membersByScore)
        {
            if (entry.Member.Equal(member))
                return rank;
            rank++;
        }
        return null;
    }

    private sealed class SortedSetEntryComparer : IComparer<SortedSetEntry>
    {
        public static SortedSetEntryComparer Instance { get; } = new();

        public int Compare(SortedSetEntry x, SortedSetEntry y)
        {
            var scoreComparison = x.Score.CompareTo(y.Score);
            return scoreComparison != 0 ? scoreComparison
                : StringComparer.Ordinal.Compare(x.Member, y.Member);
        }
    }
}
