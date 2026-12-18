using My_Redis.Commands;
using My_Redis.src.Helper;

namespace My_Redis;

public sealed class CommandDispatcher
{
    private readonly Dictionary<string, ICommandHandler> _handlers = new(StringComparer.OrdinalIgnoreCase);
    private readonly SemaphoreSlim _writeCommandGate = new(1, 1);
    private static readonly HashSet<string> SubscribedModeAllowedCommands = new(StringComparer.OrdinalIgnoreCase)
    {
        "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "PING", "QUIT"
    };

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
        if (!context.Session.IsAuthenticated && !commandName.Equal("AUTH"))
        {
            await context.Stream.WriteAsync(RespWriter.Encode("-NOAUTH Authentication required.\r\n"));
            return;
        }

        if (context.Session.IsSubscribedMode && !SubscribedModeAllowedCommands.Contains(commandName))
        {
            await context.Stream.WriteAsync(RespWriter.Error(
                $"Can't execute '{commandName.ToLowerInvariant()}' in subscribed mode"));
            return;
        }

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

        var modifiedKeyArgumentIndex = handler is IWriteCommandHandler writeHandler
            ? writeHandler.GetModifiedKeyArgumentIndex(arguments)
            : -1;
        var serializeWrite = !context.IsAofReplay &&
                             !context.Session.IsReplicationConnection &&
                             modifiedKeyArgumentIndex >= 0 &&
                             arguments.Length > modifiedKeyArgumentIndex;
        if (serializeWrite)
            await _writeCommandGate.WaitAsync();

        using var commandResponse = serializeWrite ? new MemoryStream() : null;
        try
        {
            var modifiedKey = serializeWrite
                ? Helper.Decode(arguments[modifiedKeyArgumentIndex])
                : null;
            var versionBeforeExecution = modifiedKey is null
                ? 0
                : context.Store.GetKeyVersion(modifiedKey);

            var executionContext = commandResponse is null
                ? context
                : new CommandContext(
                    context.Store, commandResponse, context.Session,
                    context.ReplicationManager, context.ReplicationStream,
                    context.IsAofReplay, context.ClientNetworkStream);
            await handler.ExecuteAsync(arguments, executionContext);

            var keyWasModified = modifiedKey is not null &&
                                 context.Store.GetKeyVersion(modifiedKey) != versionBeforeExecution;
            if (keyWasModified)
                await AofPersistence.AppendCommandAsync(arguments, context.Store);

            if (commandResponse is not null)
            {
                commandResponse.Position = 0;
                await commandResponse.CopyToAsync(context.Stream);
            }

            if (keyWasModified)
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

}
