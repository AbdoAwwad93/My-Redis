using System.Text;
using My_Redis.Commands;
using My_Redis.src.Helper;

namespace My_Redis;

public sealed class KeysCommand : ICommandHandler
{
    public string Name => "KEYS";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 2)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'keys' command"));
            return;
        }

        if (!Helper.Decode(arguments[1]).Equal("*"))
        {
            await context.Stream.WriteAsync(RespWriter.EmptyArray());
            return;
        }

        var keys = context.Store.Keys.Keys
            .Where(key => context.Store.TryGetKey(key, out _))
            .Concat(context.Store.Lists.Keys)
            .Concat(context.Store.Streams.Keys)
            .Distinct(StringComparer.Ordinal)
            .ToArray();

        var response = new StringBuilder($"*{keys.Length}\r\n");
        foreach (var key in keys)
            RespWriter.AppendBulkString(response, key);

        await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
    }
}
