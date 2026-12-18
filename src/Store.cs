using System.Collections.Concurrent;
using System.Numerics;
using System.Security.Cryptography;
using System.Text;

namespace My_Redis;

public class Store
{
    private const string ReplicationIdCharacters = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    private long _masterReplicationOffset;
    private readonly object _aclUsersLock = new();
    private readonly Dictionary<string, AclUser> _aclUsers = new(StringComparer.Ordinal)
    {
        ["default"] = new AclUser("default", enabled: true, noPass: true)
    };

    public bool IsReplica { get; }
    public string? MasterHost { get; }
    public int? MasterPort { get; }
    public string RdbDirectory { get; }
    public string RdbFilename { get; }
    public string AppendOnly { get; }
    public string AppendDirectoryName { get; }
    public string AppendFilename { get; }
    public string AppendFsync { get; }
    public string MasterReplicationId { get; } =
        RandomNumberGenerator.GetString(ReplicationIdCharacters, 40);
    public long MasterReplicationOffset => Interlocked.Read(ref _masterReplicationOffset);

    public long AdvanceMasterReplicationOffset(long byteCount) =>
        Interlocked.Add(ref _masterReplicationOffset, byteCount);

    public string? GetInitialAuthenticatedUser()
    {
        lock (_aclUsersLock)
        {
            var defaultUser = _aclUsers["default"];
            return defaultUser.Enabled && defaultUser.NoPass ? "default" : null;
        }
    }

    public AclUserSnapshot? GetAclUserSnapshot(string username)
    {
        lock (_aclUsersLock)
            return _aclUsers.TryGetValue(username, out var user) ? user.Snapshot() : null;
    }

    public bool Authenticate(string username, string password)
    {
        var candidateHash = SHA256.HashData(Encoding.UTF8.GetBytes(password));
        lock (_aclUsersLock)
        {
            if (!_aclUsers.TryGetValue(username, out var user) || !user.Enabled)
                return false;
            if (user.NoPass)
                return true;

            foreach (var passwordHash in user.PasswordHashes)
            {
                var storedHash = Convert.FromHexString(passwordHash);
                if (CryptographicOperations.FixedTimeEquals(candidateHash, storedHash))
                    return true;
            }

            return false;
        }
    }

    public bool UpdateAclUser(string username, string[] rules)
    {
        if (string.IsNullOrEmpty(username) || rules.Any(rule =>
                (rule.StartsWith('>') || rule.StartsWith('<')) && rule.Length == 1 ||
                (rule.StartsWith('#') || rule.StartsWith('!')) && !IsSha256Hash(rule[1..])))
            return false;

        lock (_aclUsersLock)
        {
            if (!_aclUsers.TryGetValue(username, out var user))
            {
                user = new AclUser(username);
                _aclUsers.Add(username, user);
            }

            foreach (var rule in rules)
            {
                if (rule.Equal("on"))
                    user.Enabled = true;
                else if (rule.Equal("off"))
                    user.Enabled = false;
                else if (rule.Equal("nopass"))
                {
                    user.NoPass = true;
                    user.PasswordHashes.Clear();
                }
                else if (rule.Equal("resetpass"))
                {
                    user.NoPass = false;
                    user.PasswordHashes.Clear();
                }
                else if (rule.Equal("reset"))
                {
                    user.Enabled = false;
                    user.NoPass = false;
                    user.PasswordHashes.Clear();
                }
                else if (rule.StartsWith('>'))
                {
                    user.NoPass = false;
                    user.PasswordHashes.Add(HashPassword(rule[1..]));
                }
                else if (rule.StartsWith('<'))
                {
                    user.PasswordHashes.Remove(HashPassword(rule[1..]));
                }
                else if (rule.StartsWith('#'))
                {
                    var hash = rule[1..];
                    user.NoPass = false;
                    user.PasswordHashes.Add(hash.ToLowerInvariant());
                }
                else if (rule.StartsWith('!'))
                {
                    var hash = rule[1..];
                    user.PasswordHashes.Remove(hash.ToLowerInvariant());
                }
                // ACL permission rules are accepted but enforced separately from authentication.
            }

            return true;
        }
    }

    private static string HashPassword(string password) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(password)));

    private static bool IsSha256Hash(string value) =>
        value.Length == 64 && value.All(Uri.IsHexDigit);

    public Store(
        bool isReplica = false,
        string? masterHost = null,
        int? masterPort = null,
        string? rdbDirectory = null,
        string rdbFilename = "dump.rdb",
        string appendOnly = "no",
        string appendDirectoryName = "appendonlydir",
        string appendFilename = "appendonly.aof",
        string appendFsync = "everysec")
    {
        IsReplica = isReplica;
        MasterHost = masterHost;
        MasterPort = masterPort;
        RdbDirectory = rdbDirectory ?? Directory.GetCurrentDirectory();
        RdbFilename = rdbFilename;
        AppendOnly = appendOnly;
        AppendDirectoryName = appendDirectoryName;
        AppendFilename = appendFilename;
        AppendFsync = appendFsync;
    }

    public ConcurrentDictionary<string, byte[]> Keys { get; } = new();
    public ConcurrentDictionary<string, long> KeyExpirationTimes { get; } = new();
    public ConcurrentDictionary<string, object> KeyLocks { get; } = new();
    public ConcurrentDictionary<string, List<string>> Lists { get; } = new();
    public ConcurrentDictionary<string, Queue<TaskCompletionSource<string>>> WaitingClients { get; } = new();
    public ConcurrentDictionary<string, object> ListLocks { get; } = new();
    public ConcurrentDictionary<string, List<StreamEntry>> Streams { get; } = new();
    public ConcurrentDictionary<string, object> StreamLocks { get; } = new();
    public ConcurrentDictionary<string, SortedSetValue> SortedSets { get; } = new();
    public ConcurrentDictionary<string, object> SortedSetLocks { get; } = new();
    public ConcurrentDictionary<string, List<TaskCompletionSource<bool>>> StreamReadWaiters { get; } = new();
    public ConcurrentDictionary<string, ConcurrentDictionary<ClientSession, byte>> ChannelSubscribers { get; } = new();
    private readonly ConcurrentDictionary<string, long> _keyVersions = new();
    public int Subscribe(ClientSession session, string channel)
    {
        var subscriptionCount = session.AddSubscribedChannel(channel);
        var subscribers = ChannelSubscribers.GetOrAdd(
            channel, _ => new ConcurrentDictionary<ClientSession, byte>());
        subscribers.TryAdd(session, 0);
        return subscriptionCount;
    }
    public int Unsubscribe(ClientSession session, string channel)
    {
        var subscriptionCount = session.RemoveSubscribedChannel(channel);
        if (ChannelSubscribers.TryGetValue(channel, out var subscribers))
            subscribers.TryRemove(session, out _);
        return subscriptionCount;
    }

    public int GetSubscriberCount(string channel) =>
        ChannelSubscribers.TryGetValue(channel, out var subscribers) ? subscribers.Count : 0;

    public int AddSortedSetMember(string key, double score, string member)
    {
        var keyLock = SortedSetLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
        {
            var sortedSet = SortedSets.GetOrAdd(key, _ => new SortedSetValue());
            var (wasAdded, wasChanged) = sortedSet.AddOrUpdate(member, score);
            if (wasChanged)
                MarkKeyModified(key);
            return wasAdded ? 1 : 0;
        }
    }
    public int? GetSortedSetMemberRank(string key, string member)
    {
        var keyLock = SortedSetLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
            return SortedSets.TryGetValue(key, out var sortedSet)
                ? sortedSet.GetRank(member)
                : null;
    }

    public int RemoveSortedSetMembers(string key, string[] members)
    {
        var keyLock = SortedSetLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
        {
            if (!SortedSets.TryGetValue(key, out var sortedSet))
                return 0;

            var removedCount = 0;
            foreach (var member in members)
            {
                if (sortedSet.RemoveMember(member))
                    removedCount++;
            }

            if (removedCount > 0)
            {
                MarkKeyModified(key);
                if (sortedSet.Count == 0)
                    SortedSets.TryRemove(key, out _);
            }

            return removedCount;
        }
    }

    public SortedSetEntry[] GetSortedSetRange(string key, long start, long stop)
    {
        var keyLock = SortedSetLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
            return SortedSets.TryGetValue(key, out var sortedSet)
                ? sortedSet.GetRange(start, stop)
                : Array.Empty<SortedSetEntry>();
    }

    public int GetSortedSetCardinality(string key)
    {
        var keyLock = SortedSetLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
            return SortedSets.TryGetValue(key, out var sortedSet)
                ? sortedSet.Count
                : 0;
    }

    public double? GetSortedSetMemberScore(string key, string member)
    {
        var keyLock = SortedSetLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
            return SortedSets.TryGetValue(key, out var sortedSet)
                ? sortedSet.GetScore(member)
                : null;
    }

    public ClientSession[] GetSubscribers(string channel) =>
        ChannelSubscribers.TryGetValue(channel, out var subscribers)
            ? subscribers.Keys.ToArray()
            : Array.Empty<ClientSession>();

    public void RemoveSubscriptions(ClientSession session)
    {
        foreach (var channel in session.ClearSubscribedChannels())
        {
            if (ChannelSubscribers.TryGetValue(channel, out var subscribers))
                subscribers.TryRemove(session, out _);
        }
    }

    public long GetKeyVersion(string key) => _keyVersions.GetValueOrDefault(key);

    public void SetKey(string key, string value, long? expiresAtUnixMilliseconds = null)
        => SetKey(key, Encoding.UTF8.GetBytes(value), expiresAtUnixMilliseconds);

    public void SetKey(string key, byte[] value, long? expiresAtUnixMilliseconds = null)
    {
        var keyLock = KeyLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
        {
            Keys[key] = value.ToArray();
            if (expiresAtUnixMilliseconds is null)
                KeyExpirationTimes.TryRemove(key, out _);
            else
                KeyExpirationTimes[key] = expiresAtUnixMilliseconds.Value;

            MarkKeyModified(key);
        }
    }

    public bool TryGetKey(string key, out string value)
    {
        if (!TryGetKeyBytes(key, out var valueBytes))
        {
            value = string.Empty;
            return false;
        }

        value = Encoding.UTF8.GetString(valueBytes);
        return true;
    }

    public bool TryGetKeyBytes(string key, out byte[] value)
    {
        var keyLock = KeyLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
        {
            if (!TryGetKeyBytesLocked(key, out var storedValue))
            {
                value = Array.Empty<byte>();
                return false;
            }

            value = storedValue.ToArray();
            return true;
        }
    }

    public int SetBit(string key, long offset, int bit)
    {
        var keyLock = KeyLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
        {
            if (!TryGetKeyBytesLocked(key, out var value))
                value = Array.Empty<byte>();

            var byteIndex = (int)(offset / 8);
            var requiredLength = byteIndex + 1;
            if (value.Length < requiredLength)
                Array.Resize(ref value, requiredLength);

            var bitMask = (byte)(1 << (7 - (int)(offset % 8)));
            var previousBit = (value[byteIndex] & bitMask) == 0 ? 0 : 1;
            if (bit == 1)
                value[byteIndex] |= bitMask;
            else
                value[byteIndex] &= (byte)~bitMask;

            Keys[key] = value;
            MarkKeyModified(key);
            return previousBit;
        }
    }
    public int BitOpAnd(string destination, string[] sources) =>
        BitOp(destination, sources, isAnd: true);

    public int BitOpOr(string destination, string[] sources) =>
        BitOp(destination, sources, isAnd: false);

    private int BitOp(string destination, string[] sources, bool isAnd)
    {
        var keysToLock = sources
            .Append(destination)
            .Distinct(StringComparer.Ordinal)
            .OrderBy(key => key, StringComparer.Ordinal)
            .ToArray();
        var locks = keysToLock
            .Select(key => KeyLocks.GetOrAdd(key, _ => new object()))
            .ToArray();

        foreach (var keyLock in locks)
            Monitor.Enter(keyLock);

        try
        {
            var sourceValues = new byte[sources.Length][];
            var resultLength = 0;
            for (var index = 0; index < sources.Length; index++)
            {
                sourceValues[index] = TryGetKeyBytesLocked(sources[index], out var sourceValue)
                    ? sourceValue
                    : Array.Empty<byte>();
                resultLength = Math.Max(resultLength, sourceValues[index].Length);
            }

            var result = new byte[resultLength];
            for (var byteIndex = 0; byteIndex < result.Length; byteIndex++)
            {
                var resultByte = isAnd ? byte.MaxValue : (byte)0;
                foreach (var sourceValue in sourceValues)
                {
                    var sourceByte = byteIndex < sourceValue.Length ? sourceValue[byteIndex] : (byte)0;
                    if (isAnd)
                        resultByte &= sourceByte;
                    else
                        resultByte |= sourceByte;
                }
                result[byteIndex] = resultByte;
            }

            Keys[destination] = result;
            KeyExpirationTimes.TryRemove(destination, out _);
            MarkKeyModified(destination);
            return result.Length;
        }
        finally
        {
            for (var index = locks.Length - 1; index >= 0; index--)
                Monitor.Exit(locks[index]);
        }
    }

    public int GetBit(string key, long offset)
    {
        var keyLock = KeyLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
        {
            if (!TryGetKeyBytesLocked(key, out var value))
                return 0;

            var byteIndex = offset / 8;
            if (byteIndex >= value.Length)
                return 0;

            var bitMask = (byte)(1 << (7 - (int)(offset % 8)));
            return (value[byteIndex] & bitMask) == 0 ? 0 : 1;
        }
    }
    public int GetStringLength(string key)
    {
        var keyLock = KeyLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
            return TryGetKeyBytesLocked(key, out var value) ? value.Length : 0;
    }
    public long GetBitCount(string key, long? start = null, long? end = null, bool bitMode = false)
    {
        var keyLock = KeyLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
        {
            if (!TryGetKeyBytesLocked(key, out var value) || value.Length == 0)
                return 0;

            var totalBits = (long)value.Length * 8;
            if (start is null && end is null)
                return CountSetBits(value, 0, totalBits - 1);

            var unitCount = bitMode ? totalBits : value.Length;
            var first = start!.Value;
            var last = end!.Value;
            if (first < 0)
                first += unitCount;
            if (last < 0)
                last += unitCount;

            if (first < 0)
                first = 0;
            if (first >= unitCount || first > last || last < 0)
                return 0;
            if (last >= unitCount)
                last = unitCount - 1;

            var firstBit = bitMode ? first : first * 8;
            var lastBit = bitMode ? last : (last + 1) * 8 - 1;
            return CountSetBits(value, firstBit, lastBit);
        }
    }

    private bool TryGetKeyBytesLocked(string key, out byte[] value)
    {
        if (KeyExpirationTimes.TryGetValue(key, out var expiresAt) &&
            expiresAt <= DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())
        {
            KeyExpirationTimes.TryRemove(key, out _);
            if (Keys.TryRemove(key, out _))
                MarkKeyModified(key);
        }

        return Keys.TryGetValue(key, out value!);
    }
    private static long CountSetBits(byte[] value, long firstBit, long lastBit)
    {
        long count = 0;
        var firstByte = firstBit / 8;
        var lastByte = lastBit / 8;

        for (var byteIndex = firstByte; byteIndex <= lastByte; byteIndex++)
        {
            var firstPosition = byteIndex == firstByte ? (int)(firstBit % 8) : 0;
            var lastPosition = byteIndex == lastByte ? (int)(lastBit % 8) : 7;
            var mask = (byte)((0xFF >> firstPosition) & (0xFF << (7 - lastPosition)));
            count += BitOperations.PopCount((uint)(value[(int)byteIndex] & mask));
        }

        return count;
    }

    public long? GetKeyExpirationTime(string key)
    {
        var keyLock = KeyLocks.GetOrAdd(key, _ => new object());
        lock (keyLock)
            return KeyExpirationTimes.TryGetValue(key, out var expiresAt) ? expiresAt : null;
    }

    public void MarkKeyModified(string key) =>
        _keyVersions.AddOrUpdate(key, 1, (_, currentVersion) => currentVersion + 1);
}
public class StreamEntry
{
    public string Id { get; set; }
    public Dictionary<string, string> Fields { get; set; }= new();
    public StreamEntry(string Id)
    {
        this.Id = Id;
    }
}
