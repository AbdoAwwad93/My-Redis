using System.Globalization;
using System.Text;
using My_Redis.src.Helper;

namespace My_Redis.Commands;

public sealed class ZAddCommand : IWriteCommandHandler
{
    public string Name => "ZADD";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 4)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'zadd' command"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        if (!double.TryParse(Helper.Decode(arguments[2]), NumberStyles.Float,
                CultureInfo.InvariantCulture, out var score) || double.IsNaN(score))
        {
            await context.Stream.WriteAsync(RespWriter.Error("value is not a valid float"));
            return;
        }

        var member = Helper.Decode(arguments[3]);
        var newMembers = context.Store.AddSortedSetMember(key, score, member);
        await context.Stream.WriteAsync(RespWriter.Encode($":{newMembers}\r\n"));
    }
}

public sealed class ZRankCommand : ICommandHandler
{
    public string Name => "ZRANK";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 3)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'zrank' command"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        var member = Helper.Decode(arguments[2]);
        var rank = context.Store.GetSortedSetMemberRank(key, member);

        var response = rank is null
            ? "$-1\r\n"
            : $":{rank.Value}\r\n";
        await context.Stream.WriteAsync(RespWriter.Encode(response));
    }
}
public sealed class ZRangeCommand : ICommandHandler
{
    public string Name => "ZRANGE";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 4 ||!long.TryParse(Helper.Decode(arguments[2]), out var start) ||
            !long.TryParse(Helper.Decode(arguments[3]), out var stop))
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments or invalid range indexes for 'zrange' command"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        var entries = context.Store.GetSortedSetRange(key, start, stop);
        var response = new StringBuilder($"*{entries.Length}\r\n");
        foreach (var entry in entries)
            RespWriter.AppendBulkString(response, entry.Member);

        await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
    }
}
public sealed class ZCardCommand : ICommandHandler
{
    public string Name => "ZCARD";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 2)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'zcard' command"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        var cardinality = context.Store.GetSortedSetCardinality(key);
        await context.Stream.WriteAsync(RespWriter.Encode($":{cardinality}\r\n"));
    }
}
public sealed class ZScoreCommand : ICommandHandler
{
    public string Name => "ZSCORE";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 3)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'zscore' command"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        var member = Helper.Decode(arguments[2]);
        var score = context.Store.GetSortedSetMemberScore(key, member);
        if (score is null)
        {
            await context.Stream.WriteAsync(RespWriter.Encode("$-1\r\n"));
            return;
        }

        var response = new StringBuilder();
        RespWriter.AppendBulkString(
            response, score.Value.ToString("G", CultureInfo.InvariantCulture));
        await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
    }
}
public sealed class ZRemCommand : IWriteCommandHandler
{
    public string Name => "ZREM";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length < 3)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'zrem' command"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        var members = arguments.Skip(2).Select(Helper.Decode).ToArray();
        var removedCount = context.Store.RemoveSortedSetMembers(key, members);
        await context.Stream.WriteAsync(RespWriter.Encode($":{removedCount}\r\n"));
    }
}
