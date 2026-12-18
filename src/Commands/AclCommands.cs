using My_Redis.src.Helper;

namespace My_Redis.Commands;

public sealed class AclCommand : ICommandHandler
{
    public string Name => "ACL";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length == 2 && Helper.Decode(arguments[1]).Equal("WHOAMI"))
        {
            await context.Stream.WriteAsync(RespWriter.Encode("$7\r\ndefault\r\n"));
            return;
        }

        if (arguments.Length == 3 && Helper.Decode(arguments[1]).Equal("GETUSER"))
        {
            var user = Helper.Decode(arguments[2]);
            var response = user.Equal("default")
                ? "*4\r\n$5\r\nflags\r\n*1\r\n$6\r\nnopass\r\n$9\r\npasswords\r\n*0\r\n"
                : "*-1\r\n";
            await context.Stream.WriteAsync(RespWriter.Encode(response));
            return;
        }

        await context.Stream.WriteAsync(RespWriter.Error("unsupported ACL subcommand or invalid arguments"));
    }
}
