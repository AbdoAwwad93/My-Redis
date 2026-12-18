using My_Redis;
using System.Net.Sockets;

namespace My_Redis.Commands;

public interface ICommandHandler
{
    string Name { get; }
    Task ExecuteAsync(byte[][] arguments, CommandContext context);
}
public interface IWriteCommandHandler : ICommandHandler
{
    int GetModifiedKeyArgumentIndex(byte[][] arguments) => 1;
}

public sealed class CommandContext(
    Store store,
    Stream stream,
    ClientSession session,
    ReplicationManager replicationManager,
    Stream? replicationStream = null,
    bool isAofReplay = false,
    NetworkStream? clientNetworkStream = null)
{
    public Store Store { get; } = store;
    public Stream Stream { get; } = stream;
    public ClientSession Session { get; } = session;
    public ReplicationManager ReplicationManager { get; } = replicationManager;
    public Stream? ReplicationStream { get; } = replicationStream;
    public bool IsAofReplay { get; } = isAofReplay;
    public NetworkStream? ClientNetworkStream { get; } = clientNetworkStream;
}

