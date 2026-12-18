using System.Text;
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
            if (!user.Equal("default"))
            {
                await context.Stream.WriteAsync(RespWriter.Encode("*-1\r\n"));
                return;
            }

            var (noPass, passwordHashes) = context.Store.GetDefaultUserAclState();
            var response = new StringBuilder("*4\r\n");
            RespWriter.AppendBulkString(response, "flags");
            response.Append(noPass ? "*1\r\n" : "*0\r\n");
            if (noPass)
                RespWriter.AppendBulkString(response, "nopass");

            RespWriter.AppendBulkString(response, "passwords");
            response.Append('*').Append(passwordHashes.Length).Append("\r\n");
            foreach (var passwordHash in passwordHashes)
                RespWriter.AppendBulkString(response, passwordHash);

            await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
            return;
        }

        if (arguments.Length == 4 && Helper.Decode(arguments[1]).Equal("SETUSER"))
        {
            var user = Helper.Decode(arguments[2]);
            var passwordRule = Helper.Decode(arguments[3]);
            if (!user.Equal("default") || passwordRule.Length < 2 || passwordRule[0] != '>')
            {
                await context.Stream.WriteAsync(RespWriter.Error("invalid ACL SETUSER password rule"));
                return;
            }

            context.Store.AddDefaultUserPassword(passwordRule[1..]);
            await context.Stream.WriteAsync(RespWriter.OK());
            return;
        }

        await context.Stream.WriteAsync(RespWriter.Error("unsupported ACL subcommand or invalid arguments"));
    }
}
