using System.Net.Sockets;
using My_Redis.Commands;
using My_Redis.RESP;
using My_Redis.src.Helper;

namespace My_Redis;

public sealed class CommandProcessor
{
    private readonly IReadOnlyDictionary<string, ICommandHandler> _handlers;
    private readonly Store _store;

    public CommandProcessor(Store store)
    {
        _store = store;
        _handlers = new ICommandHandler[]
        {
            new PingCommand(),
            new EchoCommand(),
            new SetCommand(),
            new GetCommand(),
            new INCRCommand(),
            new PushCommand("RPUSH", prepend: false),
            new PushCommand("LPUSH", prepend: true),
            new LRangeCommand(),
            new LLenCommand(),
            new LPopCommand(),
            new BLPopCommand(),
            new TypeCommand(),
            new XAddCommand(),
            new XRangeCommand(),
            new XReadCommand(),
            new MULTICommand()
        }.ToDictionary(handler => handler.Name, StringComparer.OrdinalIgnoreCase);
    }

    public async Task HandleClientAsync(Socket client)
    {
        using var stream = new NetworkStream(client);
        var parser = new RespParser(stream);
        var transactionActive = false;
        var queuedCommands = new Queue<byte[][]>();

        while (true)
        {
            var arguments = await parser.ReadCommandAsync();
            if (arguments is null)
                break;

            if (arguments.Length == 0)
            {
                await stream.WriteAsync(RespWriter.Error("empty command"));
                continue;
            }

            var commandName = Helper.Decode(arguments[0]);
            if (commandName.Equal("EXEC"))
            {
                if (!transactionActive)
                {
                    await stream.WriteAsync(RespWriter.Error("EXEC without MULTI"));
                    continue;
                }

                transactionActive = false;
                using (var transactionResponse = new MemoryStream())
                {
                    await transactionResponse.WriteAsync(RespWriter.Encode($"*{queuedCommands.Count}\r\n"));
                    while (queuedCommands.TryDequeue(out var queuedArguments))
                    {
                        var queuedName = Helper.Decode(queuedArguments[0]);
                        using var commandResponse = new MemoryStream();
                        if (_handlers.TryGetValue(queuedName, out var queuedHandler))
                            await queuedHandler.ExecuteAsync(queuedArguments, _store, commandResponse);
                        else
                            await commandResponse.WriteAsync(RespWriter.Error($"unknown command '{queuedName}'"));

                        commandResponse.Position = 0;
                        await commandResponse.CopyToAsync(transactionResponse);
                    }

                    await stream.WriteAsync(transactionResponse.ToArray());
                }
                continue;
            }
            
            if (commandName.Equal("DISCARD") && transactionActive)
            {
                transactionActive = false;
                await stream.WriteAsync(RespWriter.OK());
                continue;
            }
            else if (commandName.Equal("DISCARD") && !transactionActive)
            {
                await stream.WriteAsync(RespWriter.Error("DISCARD without MULTI"));
                continue;
            }

            if (transactionActive)
            {
                queuedCommands.Enqueue(arguments);
                await stream.WriteAsync(RespWriter.Encode("+QUEUED\r\n"));
                continue;
            }

            if (!_handlers.TryGetValue(commandName, out var handler))
            {
                await stream.WriteAsync(RespWriter.Error($"unknown command '{commandName}'"));
                continue;
            }

            await handler.ExecuteAsync(arguments, _store, stream);
            if (commandName.Equal("MULTI")) transactionActive = true;
        }
    }
}
