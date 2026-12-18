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

        var previousBit = context.Store.SetBit(key, offset, bitText.Equal("1") ? 1 : 0);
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

public sealed class BitCountCommand : ICommandHandler
{
    public string Name => "BITCOUNT";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length is not (2 or 4 or 5))
        {
            await context.Stream.WriteAsync(RespWriter.Error("syntax error"));
            return;
        }

        long? start = null;
        long? end = null;
        var bitMode = false;
        if (arguments.Length >= 4)
        {
            if (!long.TryParse(Helper.Decode(arguments[2]), NumberStyles.Integer,
                    CultureInfo.InvariantCulture, out var parsedStart) ||
                !long.TryParse(Helper.Decode(arguments[3]), NumberStyles.Integer,
                    CultureInfo.InvariantCulture, out var parsedEnd))
            {
                await context.Stream.WriteAsync(RespWriter.Error("syntax error"));
                return;
            }

            start = parsedStart;
            end = parsedEnd;

            if (arguments.Length == 5)
            {
                var unit = Helper.Decode(arguments[4]);
                if (unit.Equal("BIT"))
                    bitMode = true;
                else if (!unit.Equal("BYTE"))
                {
                    await context.Stream.WriteAsync(RespWriter.Error("syntax error"));
                    return;
                }
            }
        }

        var key = Helper.Decode(arguments[1]);
        var count = context.Store.GetBitCount(key, start, end, bitMode);
        await context.Stream.WriteAsync(RespWriter.Encode($":{count}\r\n"));
    }
}

public sealed class BitOpCommand : IWriteCommandHandler
{
    public string Name => "BITOP";

    public int GetModifiedKeyArgumentIndex(byte[][] arguments) => 2;

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length < 4)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'bitop' command"));
            return;
        }

        var operation = Helper.Decode(arguments[1]);
        var destination = Helper.Decode(arguments[2]);
        var sources = arguments.Skip(3).Select(Helper.Decode).ToArray();
        int resultLength;

        if (operation.Equal("AND"))
            resultLength = context.Store.BitOpAnd(destination, sources);
        else if (operation.Equal("OR"))
            resultLength = context.Store.BitOpOr(destination, sources);
        else
        {
            await context.Stream.WriteAsync(RespWriter.Error("unsupported bit operation"));
            return;
        }

        await context.Stream.WriteAsync(RespWriter.Encode($":{resultLength}\r\n"));
    }
}
