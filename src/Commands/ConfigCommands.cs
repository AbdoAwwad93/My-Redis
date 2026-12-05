using System.Text;
using My_Redis.Commands;
using My_Redis.src.Helper;

namespace My_Redis;

public sealed class ConfigCommand : ICommandHandler
{
    public string Name => "CONFIG";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length < 3 || !Helper.Decode(arguments[1]).Equal("GET"))
        {
            await context.Stream.WriteAsync(RespWriter.Error("syntax error"));
            return;
        }

        var pairs = new List<(string Name, string Value)>();
        for (var i = 2; i < arguments.Length; i++)
        {
            var requestedName = Helper.Decode(arguments[i]);
            if (requestedName.Equal("dir"))
                pairs.Add(("dir", context.Store.RdbDirectory));
            else if (requestedName.Equal("dbfilename"))
                pairs.Add(("dbfilename", context.Store.RdbFilename));
        }

        var response = new StringBuilder($"*{pairs.Count * 2}\r\n");
        foreach (var pair in pairs)
        {
            RespWriter.AppendBulkString(response, pair.Name);
            RespWriter.AppendBulkString(response, pair.Value);
        }

        await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
    }
}
