using System.Collections.Concurrent;
using System.Security.Cryptography;

namespace My_Redis;

public class Store
{
    private const string ReplicationIdCharacters = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    private long _masterReplicationOffset;

    public bool IsReplica { get; }
    public string? MasterHost { get; }
    public int? MasterPort { get; }
    public string RdbDirectory { get; }
    public string RdbFilename { get; }
    public string MasterReplicationId { get; } =
        RandomNumberGenerator.GetString(ReplicationIdCharacters, 40);
    public long MasterReplicationOffset => Interlocked.Read(ref _masterReplicationOffset);

    public long AdvanceMasterReplicationOffset(long byteCount) =>
        Interlocked.Add(ref _masterReplicationOffset, byteCount);

    public Store(
        bool isReplica = false,
        string? masterHost = null,
        int? masterPort = null,
        string? rdbDirectory = null,
        string rdbFilename = "dump.rdb")
    {
        IsReplica = isReplica;
        MasterHost = masterHost;
        MasterPort = masterPort;
        RdbDirectory = rdbDirectory ?? Directory.GetCurrentDirectory();
        RdbFilename = rdbFilename;
    }

    public ConcurrentDictionary<string, string> Keys { get; } = new();
    public ConcurrentDictionary<string, List<string>> Lists { get; } = new();
    public ConcurrentDictionary<string, Queue<TaskCompletionSource<string>>> WaitingClients { get; } = new();
    public ConcurrentDictionary<string, object> ListLocks { get; } = new();
    public ConcurrentDictionary<string, List<StreamEntry>> Streams { get; } = new();
    public ConcurrentDictionary<string, object> StreamLocks { get; } = new();
    public ConcurrentDictionary<string, List<TaskCompletionSource<bool>>> StreamReadWaiters { get; } = new();
    private readonly ConcurrentDictionary<string, long> _keyVersions = new();

    public long GetKeyVersion(string key) => _keyVersions.GetValueOrDefault(key);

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
