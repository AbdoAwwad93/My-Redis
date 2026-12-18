using System.Text;
using System.Net.Sockets;
using My_Redis.src.Helper;

namespace My_Redis.Commands;

public sealed class PingCommand : ICommandHandler
{
    public string Name => "PING";
    public Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        var response = context.Session.IsSubscribedMode
            ? "*2\r\n$4\r\npong\r\n$0\r\n\r\n"
            : "+PONG\r\n";
        return context.Stream.WriteAsync(RespWriter.Encode(response)).AsTask();
    }
}

public sealed class EchoCommand : ICommandHandler
{
    public string Name => "ECHO";

    public Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        var stream = context.Stream;
        if (arguments.Length != 2)
            return stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'echo' command")).AsTask();

        var value = Helper.Decode(arguments[1]);
        var response = RespWriter.Encode($"${value.Length}\r\n{value}\r\n");
        return stream.WriteAsync(response).AsTask();
    }
}

public sealed class SetCommand : IWriteCommandHandler
{
    public string Name => "SET";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        var store = context.Store;
        var stream = context.Stream;
        if (arguments.Length is not (3 or 5))
        {
            await stream.WriteAsync(RespWriter.Error("invalid command options"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        var value = Helper.Decode(arguments[2]);
        if (arguments.Length == 3)
        {
            store.SetKey(key, value);
            await stream.WriteAsync(RespWriter.OK());
            return;
        }

        var option = Helper.Decode(arguments[3]);
        if (!option.Equal("PX") && !option.Equal("EX"))
        {
            await stream.WriteAsync(RespWriter.Error("not supported option"));
            return;
        }
        if (!long.TryParse(Helper.Decode(arguments[4]), out var time) || time <= 0)
        {
            await stream.WriteAsync(RespWriter.Error("invalid expire value"));
            return;
        }

        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        if (option.Equal("EX"))
        {
            if (time > (long.MaxValue - now) / 1000)
            {
                await stream.WriteAsync(RespWriter.Error("invalid expire value"));
                return;
            }
            time *= 1000;
        }

        if (time > long.MaxValue - now)
        {
            await stream.WriteAsync(RespWriter.Error("invalid expire value"));
            return;
        }

        var expiresAt = now + time;
        store.SetKey(key, value, expiresAt);
        await stream.WriteAsync(RespWriter.OK());
    }
}

public sealed class GetCommand : ICommandHandler
{
    public string Name => "GET";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        var store = context.Store;
        var stream = context.Stream;
        if (arguments.Length != 2)
        {
            await stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'get' command"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        if (!store.TryGetKeyBytes(key, out var value))
        {
            await stream.WriteAsync(RespWriter.Encode("$-1\r\n"));
            return;
        }

        await stream.WriteAsync(RespWriter.BulkString(value));
    }
}
public sealed class StrLenCommand : ICommandHandler
{
    public string Name => "STRLEN";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 2)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'strlen' command"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        var length = context.Store.GetStringLength(key);
        await context.Stream.WriteAsync(RespWriter.Encode($":{length}\r\n"));
    }
}

public sealed class TypeCommand : ICommandHandler
{
    public string Name => "TYPE";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        var store = context.Store;
        var stream = context.Stream;
        if (arguments.Length != 2)
        {
            await stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'type' command"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        var type = store.TryGetKey(key, out _) ? "string"
            : store.SortedSets.ContainsKey(key) ? "zset"
            : store.Streams.ContainsKey(key) ? "stream"
            : "none";
        await stream.WriteAsync(RespWriter.Encode($"+{type}\r\n"));
    }
}
public sealed class InfoCommand : ICommandHandler
{
    public string Name => "INFO";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length > 2)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'info' command"));
            return;
        }

        var response = new StringBuilder();
        if (arguments.Length == 1 || Helper.Decode(arguments[1]).Equal("replication"))
        {
            var role = context.Store.IsReplica ? "slave" : "master";
            var replicationInfo =
                $"role:{role}\r\n" +
                $"master_replid:{context.Store.MasterReplicationId}\r\n" +
                $"master_repl_offset:{context.Store.MasterReplicationOffset}";
            RespWriter.AppendBulkString(response, replicationInfo);
        }

        await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
    }
}

public sealed class INCRCommand : IWriteCommandHandler
{
    public string Name => "INCR";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        var store = context.Store;
        var stream = context.Stream;
        if (arguments.Length != 2)
        {
            await stream.WriteAsync(RespWriter.Error("Invalid command arguments"));
            return;
        }
        var key = Helper.Decode(arguments[1]);
        int num;
        if (!store.TryGetKey(key, out var value))
        {
            num = 1;
        }
        else if (!int.TryParse(value, out num))
        {
            await stream.WriteAsync(RespWriter.Error("value is not an integer or out of range"));
            return;
        }
        else
        {
            num++;
        }
        store.SetKey(key, num.ToString(), store.GetKeyExpirationTime(key));
        await stream.WriteAsync(RespWriter.Encode($":{num}\r\n"));
    }
}
