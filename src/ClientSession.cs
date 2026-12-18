namespace My_Redis;

public sealed class ClientSession
{
    private readonly Queue<byte[][]> _queuedCommands = new();
    private readonly Dictionary<string, long> _watchedKeyVersions = new(StringComparer.Ordinal);
    private readonly HashSet<string> _subscribedChannels = new(StringComparer.Ordinal);
    private Stream? _clientOutputStream;

    public string? AuthenticatedUser { get; private set; }
    public bool IsAuthenticated => AuthenticatedUser is not null;
    public bool TransactionActive { get; private set; }
    public bool IsReplicationConnection { get; private set; }
    public bool IsSubscribedMode { get; private set; }
    public long ReplicationOffset { get; private set; }
    public long LastWriteReplicationOffset { get; private set; }
    public ClientSession(string? authenticatedUser = "default") => AuthenticatedUser = authenticatedUser;

    public void MarkAsAuthenticated(string username) => AuthenticatedUser = username;
    public int AddSubscribedChannel(string channel)
    {
        lock (_subscribedChannels)
        {
            _subscribedChannels.Add(channel);
            IsSubscribedMode = true;
            return _subscribedChannels.Count;
        }
    }
    public int RemoveSubscribedChannel(string channel)
    {
        lock (_subscribedChannels)
        {
            _subscribedChannels.Remove(channel);
            IsSubscribedMode = _subscribedChannels.Count > 0;
            return _subscribedChannels.Count;
        }
    }

    public string[] GetSubscribedChannels()
    {
        lock (_subscribedChannels)
            return _subscribedChannels.ToArray();
    }

    public Stream AttachClientOutputStream(Stream stream)
    {
        _clientOutputStream = new SynchronizedWriteStream(stream);
        return _clientOutputStream;
    }

    public async Task SendPubMessageAsync(byte[] message)
    {
        if (_clientOutputStream is not null)
            await _clientOutputStream.WriteAsync(message.AsMemory());
    }

    public string[] ClearSubscribedChannels()
    {
        lock (_subscribedChannels)
        {
            var channels = _subscribedChannels.ToArray();
            _subscribedChannels.Clear();
            IsSubscribedMode = false;
            return channels;
        }
    }

    public void MarkAsReplicationConnection() => IsReplicationConnection = true;

    public void AddReplicationBytes(long byteCount) => ReplicationOffset += byteCount;

    public void RecordWriteReplicationOffset(long offset) => LastWriteReplicationOffset = offset;

    public bool TryBeginTransaction()
    {
        if (TransactionActive)
            return false;

        TransactionActive = true;
        return true;
    }

    public void QueueCommand(byte[][] arguments) => _queuedCommands.Enqueue(arguments);

    public void WatchKey(string key, Store store) =>
        _watchedKeyVersions.TryAdd(key, store.GetKeyVersion(key));
    public void UnWatchKeys() => _watchedKeyVersions.Clear();
    public bool TryCompleteTransaction(Store store, out byte[][][] queuedCommands)
    {
        var watchedKeyWasModified = _watchedKeyVersions.Any(
            watched => store.GetKeyVersion(watched.Key) != watched.Value);

        TransactionActive = false;
        _watchedKeyVersions.Clear();

        if (watchedKeyWasModified)
        {
            _queuedCommands.Clear();
            queuedCommands = Array.Empty<byte[][]>();
            return false;
        }

        queuedCommands = _queuedCommands.ToArray();
        _queuedCommands.Clear();
        return true;
    }

    public void DiscardTransaction()
    {
        TransactionActive = false;
        _queuedCommands.Clear();
        _watchedKeyVersions.Clear();
    }
}
