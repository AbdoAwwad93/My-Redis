using System.Net.Sockets;
using My_Redis.Commands;

namespace My_Redis;

public sealed class MULTICommand : ICommandHandler
{
    public string Name => "MULTI";

    public async Task ExecuteAsync(byte[][] arguments, Store store, Stream stream)
    {
        await stream.WriteAsync(RespWriter.OK());
    }
}
