using My_Redis.src.Helper;

namespace My_Redis.Commands;

public sealed class AuthCommand : ICommandHandler
{
    public string Name => "AUTH";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length is not (2 or 3))
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'auth' command"));
            return;
        }

        var username = arguments.Length == 2 ? "default" : Helper.Decode(arguments[1]);
        var password = Helper.Decode(arguments[^1]);
        if (!context.Store.Authenticate(username, password))
        {
            await context.Stream.WriteAsync(RespWriter.Encode("-WRONGPASS invalid username-password pair or user is disabled.\r\n"));
            return;
        }

        context.Session.MarkAsAuthenticated(username);
        await context.Stream.WriteAsync(RespWriter.OK());
    }
}
