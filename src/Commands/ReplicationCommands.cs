using System.Net.Sockets;
using My_Redis.Commands;

namespace My_Redis;

public sealed class REPLCONFCommand : ICommandHandler
{
    public string Name => "REPLCONF";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context) =>
       await context.Stream.WriteAsync(RespWriter.OK());
}

public sealed class PSYNCCommand : ICommandHandler
{
    public string Name => "PSYNC";

    private static readonly byte[] EmptyRdb = Convert.FromBase64String(
        "UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog==");

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        var response = $"+FULLRESYNC {context.Store.MasterReplicationId} {context.Store.MasterReplicationOffset}\r\n";
        await context.Stream.WriteAsync(RespWriter.Encode(response));
        await context.Stream.WriteAsync(RespWriter.Encode($"${EmptyRdb.Length}\r\n"));
        await context.Stream.WriteAsync(EmptyRdb);

        if (context.Stream is NetworkStream replicaStream)
        {
            context.Session.MarkAsReplicationConnection();
            context.ReplicationManager.RegisterReplica(replicaStream);
        }
    }
}
