using System.Net.Sockets;
using System.Text;
using My_Redis.Commands;
using My_Redis.src.Helper;

namespace My_Redis;

public sealed class REPLCONFCommand : ICommandHandler
{
    public string Name => "REPLCONF";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (context.Session.IsReplicationConnection && arguments.Length >= 2 &&
            Helper.Decode(arguments[1]).Equal("GETACK"))
        {
            var responseStream = context.ReplicationStream ?? context.Stream;
            var response = new StringBuilder("*3\r\n");
            RespWriter.AppendBulkString(response, "REPLCONF");
            RespWriter.AppendBulkString(response, "ACK");
            RespWriter.AppendBulkString(response, context.Session.ReplicationOffset.ToString());
            await responseStream.WriteAsync(RespWriter.Encode(response.ToString()));
            return;
        }

        await context.Stream.WriteAsync(RespWriter.OK());
    }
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
