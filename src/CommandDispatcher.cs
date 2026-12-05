using My_Redis.Commands;
using My_Redis.src.Helper;

namespace My_Redis;

public sealed class CommandDispatcher
{
    private readonly Dictionary<string, ICommandHandler> _handlers = new(StringComparer.OrdinalIgnoreCase);
    private readonly SemaphoreSlim _writeCommandGate = new(1, 1);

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

        var serializeWrite = !context.Session.IsReplicationConnection &&
                             IsWriteCommand(commandName) && arguments.Length > 1;
        if (serializeWrite)
            await _writeCommandGate.WaitAsync();

        try
        {
            var modifiedKey = serializeWrite ? Helper.Decode(arguments[1]) : null;
            var versionBeforeExecution = modifiedKey is null
                ? 0
                : context.Store.GetKeyVersion(modifiedKey);

            await handler.ExecuteAsync(arguments, context);

            if (modifiedKey is not null && context.Store.GetKeyVersion(modifiedKey) != versionBeforeExecution)
                await context.ReplicationManager.PropagateCommandAsync(
                    arguments, context.Store, context.Session);
        }
        finally
        {
            if (serializeWrite)
                _writeCommandGate.Release();
        }
    }

    private static bool IsTransactionControlCommand(string commandName) =>
        commandName.Equal("MULTI") || commandName.Equal("WATCH") ||
        commandName.Equal("EXEC") || commandName.Equal("DISCARD");
    private static bool IsWriteCommand(string commandName) =>
        commandName.Equal("SET") || commandName.Equal("INCR") ||
        commandName.Equal("LPUSH") || commandName.Equal("RPUSH") ||
        commandName.Equal("LPOP") || commandName.Equal("XADD");
}
