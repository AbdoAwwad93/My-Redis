using My_Redis.src.Helper;

namespace My_Redis.Commands;

public sealed class AclCommand : ICommandHandler
{
    public string Name => "ACL";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 2 || !Helper.Decode(arguments[1]).Equal("WHOAMI"))
        {
            await context.Stream.WriteAsync(RespWriter.Error("unsupported ACL subcommand"));
            return;
        }

        await context.Stream.WriteAsync(RespWriter.Encode("$7\r\ndefault\r\n"));
    }
}
