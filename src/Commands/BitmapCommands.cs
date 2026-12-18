using System.Globalization;
using My_Redis.src.Helper;

namespace My_Redis.Commands;

public sealed class SetBitCommand : IWriteCommandHandler
{
    public string Name => "SETBIT";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 4)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'setbit' command"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        if (!long.TryParse(Helper.Decode(arguments[2]), NumberStyles.Integer,
                CultureInfo.InvariantCulture, out var offset) ||
            offset < 0 || offset > uint.MaxValue || offset / 8 >= Array.MaxLength)
        {
            await context.Stream.WriteAsync(RespWriter.Error("bit offset is not an integer or out of range"));
            return;
        }

        var bitText = Helper.Decode(arguments[3]);
        if (bitText is not ("0" or "1"))
        {
            await context.Stream.WriteAsync(RespWriter.Error("bit is not an integer or out of range"));
            return;
        }

        var previousBit = context.Store.SetBit(key, offset, bitText == "1" ? 1 : 0);
        await context.Stream.WriteAsync(RespWriter.Encode($":{previousBit}\r\n"));
    }
}

public sealed class GetBitCommand : ICommandHandler
{
    public string Name => "GETBIT";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 3)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'getbit' command"));
            return;
        }

        if (!long.TryParse(Helper.Decode(arguments[2]), NumberStyles.Integer,
                CultureInfo.InvariantCulture, out var offset) ||
            offset < 0 || offset > uint.MaxValue)
        {
            await context.Stream.WriteAsync(RespWriter.Error("bit offset is not an integer or out of range"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        var bit = context.Store.GetBit(key, offset);
        await context.Stream.WriteAsync(RespWriter.Encode($":{bit}\r\n"));
    }
}
