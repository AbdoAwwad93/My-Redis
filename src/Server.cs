using System.Net;
using System.Net.Sockets;
using System.Text;

namespace My_Redis;

public sealed class Server
{
    private readonly TcpListener _listener;
    private readonly CommandProcessor _commandProcessor;
    private readonly Store _store;
    private readonly ReplicationManager _replicationManager = new();
    private readonly int _port;
    private TcpClient? _masterConnection;

    public Server(Store store, IPAddress address, int port)
    {
        _store = store;
        _port = port;
        _listener = new TcpListener(address, port);
        _commandProcessor = new CommandProcessor(store, _replicationManager);
    }

    public async Task RunAsync()
    {
        await _commandProcessor.ReplayAofAsync();
        _listener.Start();
        if (_store.IsReplica)
        {
            _masterConnection = new TcpClient();
            await _masterConnection.ConnectAsync(_store.MasterHost!, _store.MasterPort!.Value);
            var masterStream = _masterConnection.GetStream();
            await SendHandshakeCommandAsync(masterStream, "PING");
            await SendHandshakeCommandAsync(masterStream, "REPLCONF", "listening-port", _port.ToString());
            await SendHandshakeCommandAsync(masterStream, "REPLCONF", "capa", "psync2");
            await SendCommandAsync(masterStream, "PSYNC", "?", "-1");

            await ReadResponseLineAsync(masterStream);
            var rdbHeader = await ReadResponseLineAsync(masterStream);
            if (!rdbHeader.StartsWith('$') ||
                !int.TryParse(rdbHeader.AsSpan(1), out var rdbLength) || rdbLength < 0)
            {
                throw new InvalidDataException("Invalid RDB payload header from master");
            }

            await ReadExactlyAsync(masterStream, rdbLength);
            _ = _commandProcessor.ProcessReplicationCommandsAsync(masterStream);
        }

        while (true)
        {
            var client = await _listener.AcceptSocketAsync();
            _ = _commandProcessor.HandleClientAsync(client);
        }
    }

    private static async Task SendHandshakeCommandAsync(NetworkStream stream, params string[] arguments)
    {
        await SendCommandAsync(stream, arguments);
        await ReadResponseLineAsync(stream);
    }

    private static async Task SendCommandAsync(NetworkStream stream, params string[] arguments)
    {
        var response = new StringBuilder($"*{arguments.Length}\r\n");
        foreach (var argument in arguments)
            RespWriter.AppendBulkString(response, argument);

        await stream.WriteAsync(RespWriter.Encode(response.ToString()));
    }

    private static async Task<string> ReadResponseLineAsync(NetworkStream stream)
    {
        var buffer = new byte[1];
        using var line = new MemoryStream();
        var previousWasCarriageReturn = false;
        while (true)
        {
            if (await stream.ReadAsync(buffer.AsMemory()) == 0)
                throw new EndOfStreamException("Master closed the connection during replication handshake");

            if (previousWasCarriageReturn && buffer[0] == (byte)'\n')
            {
                var bytes = line.ToArray();
                return Encoding.ASCII.GetString(bytes, 0, bytes.Length - 1);
            }

            previousWasCarriageReturn = buffer[0] == (byte)'\r';
            line.WriteByte(buffer[0]);
        }
    }

    private static async Task ReadExactlyAsync(NetworkStream stream, int length)
    {
        var remaining = length;
        var buffer = new byte[Math.Min(length, 4096)];
        while (remaining > 0)
        {
            var bytesRead = await stream.ReadAsync(buffer.AsMemory(0, Math.Min(buffer.Length, remaining)));
            if (bytesRead == 0)
                throw new EndOfStreamException("Master closed the connection during RDB transfer");
            remaining -= bytesRead;
        }
    }
}
