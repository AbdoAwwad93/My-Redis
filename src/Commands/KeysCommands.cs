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

        var pattern = Helper.Decode(arguments[1]);

        var keys = context.Store.Keys.Keys
            .Where(key => context.Store.TryGetKey(key, out _))
            .Concat(context.Store.Lists.Keys)
            .Concat(context.Store.Streams.Keys)
            .Distinct(StringComparer.Ordinal)
            .Where(key => MatchesPattern(key, pattern))
            .ToArray();

        var response = new StringBuilder($"*{keys.Length}\r\n");
        foreach (var key in keys)
            RespWriter.AppendBulkString(response, key);

        await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
    } 
    private static bool MatchesPattern(string value, string pattern)
    {
        var valueIndex = 0;
        var patternIndex = 0;
        var lastStarIndex = -1;
        var lastStarMatchIndex = 0;

        while (valueIndex < value.Length)
        {
            if (patternIndex < pattern.Length &&
                (pattern[patternIndex] == '?' || pattern[patternIndex] == value[valueIndex]))
            {
                valueIndex++;
                patternIndex++;
            }
            else if (patternIndex < pattern.Length && pattern[patternIndex] == '*')
            {
                lastStarIndex = patternIndex++;
                lastStarMatchIndex = valueIndex;
            }
            else if (lastStarIndex >= 0)
            {
                patternIndex = lastStarIndex + 1;
                valueIndex = ++lastStarMatchIndex;
            }
            else
            {
                return false;
            }
        }

        while (patternIndex < pattern.Length && pattern[patternIndex] == '*')
            patternIndex++;

        return patternIndex == pattern.Length;
    }
}
