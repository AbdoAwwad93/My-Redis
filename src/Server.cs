using System.Net;
using System.Net.Sockets;
using System.Text;

namespace My_Redis;

public sealed class Server
{
    private readonly TcpListener _listener;
    private readonly CommandProcessor _commandProcessor;
    private readonly Store _store;
    private readonly int _port;
    private TcpClient? _masterConnection;

    public Server(Store store, IPAddress address, int port)
    {
        _store = store;
        _port = port;
        _listener = new TcpListener(address, port);
        _commandProcessor = new CommandProcessor(store);
    }

    public async Task RunAsync()
    {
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
        await ReadResponseAsync(stream);
    }

    private static async Task SendCommandAsync(NetworkStream stream, params string[] arguments)
    {
        var response = new StringBuilder($"*{arguments.Length}\r\n");
        foreach (var argument in arguments)
            RespWriter.AppendBulkString(response, argument);

        await stream.WriteAsync(RespWriter.Encode(response.ToString()));
    }

    private static async Task ReadResponseAsync(NetworkStream stream)
    {
        var buffer = new byte[1];
        var previousWasCarriageReturn = false;
        while (true)
        {
            if (await stream.ReadAsync(buffer.AsMemory()) == 0)
                throw new EndOfStreamException("Master closed the connection during replication handshake");

            if (previousWasCarriageReturn && buffer[0] == (byte)'\n')
                return;

            previousWasCarriageReturn = buffer[0] == (byte)'\r';
        }
    }
}
