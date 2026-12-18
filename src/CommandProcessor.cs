using System.Net.Sockets;
using My_Redis.Commands;

namespace My_Redis;

public sealed class CommandProcessor
{
    private readonly Store _store;
    private readonly CommandDispatcher _dispatcher;
    private readonly ReplicationManager _replicationManager;

    public CommandProcessor(Store store, ReplicationManager replicationManager)
    {
        _store = store;
        _replicationManager = replicationManager;
        _dispatcher = new CommandDispatcher();
        _dispatcher.Register(
            new PingCommand(),
            new EchoCommand(),
            new SetCommand(),
            new SetBitCommand(),
            new GeoAddCommand(),
            new GeoPosCommand(),
            new GeoDistCommand(),
            new GeoSearchCommand(),
            new GetBitCommand(),
            new BitCountCommand(),
            new BitOpCommand(),
            new ZAddCommand(),
            new ZRankCommand(),
            new ZRangeCommand(),
            new ZCardCommand(),
            new ZScoreCommand(),
            new ZRemCommand(),
            new GetCommand(),
            new StrLenCommand(),
            new InfoCommand(),
            new AclCommand(),
            new AuthCommand(),
            new ConfigCommand(),
            new KeysCommand(),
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
            new SubscribeCommand(),
            new UnsubscribeCommand(),
            new PublishCommand(),
            new REPLCONFCommand(),
            new PSYNCCommand(),
            new WAITCommand(),
            new MULTICommand(),
            new WATCHCommand(),
            new UNWATCHCommand(),
            new DISCARDCommand(),
            new EXECCommand(_dispatcher));
    }
    public async Task ReplayAofAsync()
    {
        if (!_store.AppendOnly.Equal("yes"))
            return;

        var aofPath = AofPersistence.GetActiveIncrementalFilePath(_store);
        await using var file = File.OpenRead(aofPath);
        var parser = new RespParser(file);
        var session = new ClientSession();
        using var responseSink = new MemoryStream();

        while (true)
        {
            var arguments = await parser.ReadCommandAsync();
            if (arguments is null)
                return;

            responseSink.SetLength(0);
            responseSink.Position = 0;
            var context = new CommandContext(
                _store, responseSink, session, _replicationManager,
                isAofReplay: true);
            await _dispatcher.ExecuteAsync(arguments, context);
        }
    }

    public async Task HandleClientAsync(Socket client)
    {
        using var networkStream = new NetworkStream(client);
        var session = new ClientSession(_store.GetInitialAuthenticatedUser());
        var responseStream = session.AttachClientOutputStream(networkStream);
        var parser = new RespParser(networkStream);

        try
        {
            while (true)
            {
                var arguments = await parser.ReadCommandAsync();
                if (arguments is null)
                    return;

                var context = new CommandContext(
                    _store, responseStream, session, _replicationManager,
                    clientNetworkStream: networkStream);
                await _dispatcher.ExecuteAsync(arguments, context);
            }
        }
        finally
        {
            _store.RemoveSubscriptions(session);
            _replicationManager.RemoveReplica(networkStream);
        }
    }

    public async Task ProcessReplicationCommandsAsync(Stream masterStream)
    {
        var parser = new RespParser(masterStream);
        var session = new ClientSession();
        session.MarkAsReplicationConnection();
        using var responseSink = new MemoryStream();

        while (true)
        {
            var arguments = await parser.ReadCommandAsync();
            if (arguments is null)
                return;

                var commandLength = parser.LastCommandLength;
            responseSink.SetLength(0);
            responseSink.Position = 0;
            var context = new CommandContext(
                _store, responseSink, session, _replicationManager, masterStream);
            await _dispatcher.ExecuteAsync(arguments, context);
                session.AddReplicationBytes(commandLength);
        }
    }
}
