using My_Redis.Commands;
using My_Redis.src.Helper;

namespace My_Redis;

public sealed class MULTICommand : ICommandHandler
{
    public string Name => "MULTI";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (!context.Session.TryBeginTransaction())
        {
            await context.Stream.WriteAsync(RespWriter.Error("MULTI calls can not be nested"));
            return;
        }

        await context.Stream.WriteAsync(RespWriter.OK());
    }
}

public sealed class WATCHCommand : ICommandHandler
{
    public string Name => "WATCH";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (context.Session.TransactionActive)
        {
            await context.Stream.WriteAsync(RespWriter.Error("WATCH inside MULTI is not allowed"));
            return;
        }

        if (arguments.Length < 2)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'watch' command"));
            return;
        }

        for (var i = 1; i < arguments.Length; i++)
            context.Session.WatchKey(Helper.Decode(arguments[i]), context.Store);

        await context.Stream.WriteAsync(RespWriter.OK());
    }
}

public sealed class UNWATCHCommand : ICommandHandler
{
    public string Name => "UNWATCH";
    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 1)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'Unwatch' command"));
            return;
        }
        context.Session.UnWatchKeys();
        await context.Stream.WriteAsync(RespWriter.OK());
    }
}


public sealed class DISCARDCommand : ICommandHandler
{
    public string Name => "DISCARD";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (!context.Session.TransactionActive)
        {
            await context.Stream.WriteAsync(RespWriter.Error("DISCARD without MULTI"));
            return;
        }

        context.Session.DiscardTransaction();
        await context.Stream.WriteAsync(RespWriter.OK());
    }
}

public sealed class EXECCommand(CommandDispatcher dispatcher) : ICommandHandler
{
    public string Name => "EXEC";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (!context.Session.TransactionActive)
        {
            await context.Stream.WriteAsync(RespWriter.Error("EXEC without MULTI"));
            return;
        }

        if (!context.Session.TryCompleteTransaction(context.Store, out var queuedCommands))
        {
            await context.Stream.WriteAsync(RespWriter.Encode("*-1\r\n"));
            return;
        }

        using var transactionResponse = new MemoryStream();
        await transactionResponse.WriteAsync(RespWriter.Encode($"*{queuedCommands.Length}\r\n"));
        foreach (var queuedArguments in queuedCommands)
        {
            using var commandResponse = new MemoryStream();
            var queuedContext = new CommandContext(
                context.Store, commandResponse, context.Session, context.ReplicationManager,
                context.ReplicationStream, context.IsAofReplay, context.ClientNetworkStream);
            await dispatcher.ExecuteAsync(queuedArguments, queuedContext);

            commandResponse.Position = 0;
            await commandResponse.CopyToAsync(transactionResponse);
        }

        await context.Stream.WriteAsync(transactionResponse.ToArray());
    }
}
