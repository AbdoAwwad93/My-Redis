using My_Redis.Commands;
using My_Redis.src.Helper;

namespace My_Redis;

public sealed class CommandDispatcher
{
    private readonly Dictionary<string, ICommandHandler> _handlers = new(StringComparer.OrdinalIgnoreCase);

    public void Register(params ICommandHandler[] handlers)
    {
        foreach (var handler in handlers)
            _handlers.Add(handler.Name, handler);
    }

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length == 0)
        {
            await context.Stream.WriteAsync(RespWriter.Error("empty command"));
            return;
        }

        var commandName = Helper.Decode(arguments[0]);
        if (context.Session.TransactionActive && !IsTransactionControlCommand(commandName))
        {
            context.Session.QueueCommand(arguments);
            await context.Stream.WriteAsync(RespWriter.Encode("+QUEUED\r\n"));
            return;
        }

        if (!_handlers.TryGetValue(commandName, out var handler))
        {
            await context.Stream.WriteAsync(RespWriter.Error($"unknown command '{commandName}'"));
            return;
        }

        await handler.ExecuteAsync(arguments, context);
    }

    private static bool IsTransactionControlCommand(string commandName) =>
        commandName.Equal("MULTI") || commandName.Equal("WATCH") ||
        commandName.Equal("EXEC") || commandName.Equal("DISCARD");
}
