using My_Redis.src.Helper;

namespace My_Redis.Commands;

public sealed class AuthCommand : ICommandHandler
{
    public string Name => "AUTH";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 3)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'auth' command"));
            return;
        }

        var username = Helper.Decode(arguments[1]);
        var password = Helper.Decode(arguments[2]);
        if (!username.Equal("default") || !context.Store.AuthenticateDefaultUser(password))
        {
            await context.Stream.WriteAsync(RespWriter.Encode("-WRONGPASS invalid username-password pair or user is disabled.\r\n"));
            return;
        }

        context.Session.MarkAsAuthenticated();
        await context.Stream.WriteAsync(RespWriter.OK());
    }
}
