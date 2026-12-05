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

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        var response = $"+FULLRESYNC {context.Store.MasterReplicationId} {context.Store.MasterReplicationOffset}\r\n";
        await context.Stream.WriteAsync(RespWriter.Encode(response)).AsTask();
    }
}
