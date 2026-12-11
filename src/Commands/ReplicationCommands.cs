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
        if (context.Session.IsReplicationConnection && arguments.Length >= 2)
        {
            var subcommand = Helper.Decode(arguments[1]);
            if (subcommand.Equal("GETACK") && context.ReplicationStream is not null)
            {
                var response = new StringBuilder("*3\r\n");
                RespWriter.AppendBulkString(response, "REPLCONF");
                RespWriter.AppendBulkString(response, "ACK");
                RespWriter.AppendBulkString(response, context.Session.ReplicationOffset.ToString());
                await context.ReplicationStream.WriteAsync(RespWriter.Encode(response.ToString()));
                return;
            }

            if (subcommand.Equal("ACK") && context.ClientNetworkStream is { } replicaStream &&
                arguments.Length >= 3 && long.TryParse(Helper.Decode(arguments[2]), out var offset))
            {
                context.ReplicationManager.RecordAcknowledgement(replicaStream, offset);
                return;
            }
        }

        await context.Stream.WriteAsync(RespWriter.OK());
    }
}

public sealed class WAITCommand : ICommandHandler
{
    public string Name => "WAIT";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 3 ||
            !int.TryParse(Helper.Decode(arguments[1]), out var requiredReplicas) || requiredReplicas < 0 ||
            !int.TryParse(Helper.Decode(arguments[2]), out var timeoutMilliseconds) || timeoutMilliseconds < 0)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'wait' command"));
            return;
        }

        var acknowledgedReplicas = await context.ReplicationManager.WaitForAcknowledgementsAsync(
            requiredReplicas,
            timeoutMilliseconds,
            context.Session.LastWriteReplicationOffset);
        await context.Stream.WriteAsync(RespWriter.Encode($":{acknowledgedReplicas}\r\n"));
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

        if (context.ClientNetworkStream is { } replicaStream)
        {
            context.Session.MarkAsReplicationConnection();
            context.ReplicationManager.RegisterReplica(replicaStream);
        }
    }
}
