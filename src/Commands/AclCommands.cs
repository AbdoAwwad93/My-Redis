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
            var username = context.Session.AuthenticatedUser ?? "";
            var response = new StringBuilder();
            RespWriter.AppendBulkString(response, username);
            await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
            return;
        }

        if (arguments.Length == 3 && Helper.Decode(arguments[1]).Equal("GETUSER"))
        {
            var user = Helper.Decode(arguments[2]);
            var userState = context.Store.GetAclUserSnapshot(user);
            if (userState is null)
            {
                await context.Stream.WriteAsync(RespWriter.Encode("*-1\r\n"));
                return;
            }

            var (noPass, passwordHashes) = (userState.NoPass, userState.PasswordHashes);
            var response = new StringBuilder("*4\r\n");
            RespWriter.AppendBulkString(response, "flags");
            var flags = new List<string>();
            if (!userState.Enabled)
                flags.Add("off");
            if (noPass)
                flags.Add("nopass");
            response.Append('*').Append(flags.Count).Append("\r\n");
            foreach (var flag in flags)
                RespWriter.AppendBulkString(response, flag);

            RespWriter.AppendBulkString(response, "passwords");
            response.Append('*').Append(passwordHashes.Length).Append("\r\n");
            foreach (var passwordHash in passwordHashes)
                RespWriter.AppendBulkString(response, passwordHash);

            await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
            return;
        }

        if (arguments.Length >= 3 && Helper.Decode(arguments[1]).Equal("SETUSER"))
        {
            var user = Helper.Decode(arguments[2]);
            var rules = arguments.Skip(3).Select(Helper.Decode).ToArray();
            if (!context.Store.UpdateAclUser(user, rules))
            {
                await context.Stream.WriteAsync(RespWriter.Error("invalid ACL SETUSER rule"));
                return;
            }

            await context.Stream.WriteAsync(RespWriter.OK());
            return;
        }

        await context.Stream.WriteAsync(RespWriter.Error("unsupported ACL subcommand or invalid arguments"));
    }
}
