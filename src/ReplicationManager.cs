using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Text;

namespace My_Redis;

public sealed class ReplicationManager
{
    private static readonly byte[] CrLf = [(byte)'\r', (byte)'\n'];
    private readonly ConcurrentDictionary<NetworkStream, SemaphoreSlim> _replicas = new();

    public void RegisterReplica(NetworkStream stream) =>
        _replicas.TryAdd(stream, new SemaphoreSlim(1, 1));

    public void RemoveReplica(NetworkStream stream) => _replicas.TryRemove(stream, out _);

    public async Task PropagateCommandAsync(byte[][] arguments)
    {
        var command = EncodeCommand(arguments);
        foreach (var replica in _replicas)
        {
            await replica.Value.WaitAsync();
            try
            {
                await replica.Key.WriteAsync(command);
            }
            catch (IOException)
            {
                RemoveReplica(replica.Key);
            }
            catch (SocketException)
            {
                RemoveReplica(replica.Key);
            }
            catch (ObjectDisposedException)
            {
                RemoveReplica(replica.Key);
            }
            finally
            {
                replica.Value.Release();
            }
        }
    }

    private static byte[] EncodeCommand(byte[][] arguments)
    {
        using var encodedCommand = new MemoryStream();
        WriteAscii(encodedCommand, $"*{arguments.Length}\r\n");
        foreach (var argument in arguments)
        {
            WriteAscii(encodedCommand, $"${argument.Length}\r\n");
            encodedCommand.Write(argument);
            encodedCommand.Write(CrLf);
        }

        return encodedCommand.ToArray();
    }

    private static void WriteAscii(Stream stream, string text) =>
        stream.Write(Encoding.ASCII.GetBytes(text));
}
