using System.Globalization;
using System.Text;
using My_Redis.src.Helper;

namespace My_Redis.Commands;

public sealed class GeoAddCommand : IWriteCommandHandler
{
    public string Name => "GEOADD";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 5)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'geoadd' command"));
            return;
        }

        var longitudeIsValid = double.TryParse(
                Helper.Decode(arguments[2]), NumberStyles.Float, CultureInfo.InvariantCulture,
                out var longitude) &&
            double.IsFinite(longitude) && longitude is >= -180 and <= 180;
        var latitudeIsValid = double.TryParse(
                Helper.Decode(arguments[3]), NumberStyles.Float, CultureInfo.InvariantCulture,
                out var latitude) &&
            double.IsFinite(latitude) && latitude is >= -85.05112878 and <= 85.05112878;

        if (!longitudeIsValid || !latitudeIsValid)
        {
            var invalidCoordinates = new List<string>();
            if (!longitudeIsValid)
                invalidCoordinates.Add("longitude");
            if (!latitudeIsValid)
                invalidCoordinates.Add("latitude");

            await context.Stream.WriteAsync(RespWriter.Error(
                $"invalid {string.Join(" and ", invalidCoordinates)} value"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        var member = Helper.Decode(arguments[4]);
        var score = GeoScoreEncoder.Calculate(longitude, latitude);
        var addedMembers = context.Store.AddSortedSetMember(key, score, member);
        await context.Stream.WriteAsync(RespWriter.Encode($":{addedMembers}\r\n"));
    }
}
public sealed class GeoPosCommand : ICommandHandler
{
    public string Name => "GEOPOS";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length < 3)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'geopos' command"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        var response = new StringBuilder($"*{arguments.Length - 2}\r\n");

        foreach (var memberArgument in arguments.Skip(2))
        {
            var member = Helper.Decode(memberArgument);
            var score = context.Store.GetSortedSetMemberScore(key, member);
            if (score is null)
            {
                response.Append("*-1\r\n");
                continue;
            }

            var (longitude, latitude) = GeoScoreEncoder.Decode(score.Value);
            response.Append("*2\r\n");
            RespWriter.AppendBulkString(response, longitude.ToString("G", CultureInfo.InvariantCulture));
            RespWriter.AppendBulkString(response, latitude.ToString("G", CultureInfo.InvariantCulture));
        }

        await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
    }
}
public sealed class GeoDistCommand : ICommandHandler
{
    public string Name => "GEODIST";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length is < 4 or > 5)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'geodist' command"));
            return;
        }

        var key = Helper.Decode(arguments[1]);
        var firstMember = Helper.Decode(arguments[2]);
        var secondMember = Helper.Decode(arguments[3]);
        var firstScore = context.Store.GetSortedSetMemberScore(key, firstMember);
        var secondScore = context.Store.GetSortedSetMemberScore(key, secondMember);

        if (firstScore is null || secondScore is null)
        {
            await context.Stream.WriteAsync(RespWriter.Encode("$-1\r\n"));
            return;
        }

        var unit = arguments.Length == 5 ? Helper.Decode(arguments[4]) : "m";
        var unitDivisor = unit switch
        {
            var value when value.Equal("m") => 1d,
            var value when value.Equal("km") => 1_000d,
            var value when value.Equal("mi") => 1_609.344d,
            var value when value.Equal("ft") => 0.3048d,
            _ => 0d
        };

        if (unitDivisor == 0)
        {
            await context.Stream.WriteAsync(RespWriter.Error("unsupported unit provided. please use m, km, ft, mi"));
            return;
        }

        var distance = GeoScoreEncoder.DistanceMeters(firstScore.Value, secondScore.Value) / unitDivisor;
        var response = new StringBuilder();
        RespWriter.AppendBulkString(response, distance.ToString("G", CultureInfo.InvariantCulture));
        await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
    }
}
