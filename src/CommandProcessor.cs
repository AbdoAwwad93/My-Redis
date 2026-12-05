using System.Net.Sockets;
using My_Redis.Commands;
using My_Redis.RESP;

namespace My_Redis;

public sealed class CommandProcessor
{
    private readonly Store _store;
    private readonly CommandDispatcher _dispatcher;

    public CommandProcessor(Store store)
    {
        _store = store;
        _dispatcher = new CommandDispatcher();
        _dispatcher.Register(
            new PingCommand(),
            new EchoCommand(),
            new SetCommand(),
            new GetCommand(),
            new InfoCommand(),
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
            new REPLCONFCommand(),
            new PSYNCCommand(),
            new MULTICommand(),
            new WATCHCommand(),
            new UNWATCHCommand(),
            new DISCARDCommand(),
            new EXECCommand(_dispatcher));
    }

    public async Task HandleClientAsync(Socket client)
    {
        using var stream = new NetworkStream(client);
        var parser = new RespParser(stream);
        var session = new ClientSession();

        while (true)
        {
            var arguments = await parser.ReadCommandAsync();
            if (arguments is null)
                return;

            var context = new CommandContext(_store, stream, session);
            await _dispatcher.ExecuteAsync(arguments, context);
        }
    }
}
