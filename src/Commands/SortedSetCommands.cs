using System.Globalization;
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
