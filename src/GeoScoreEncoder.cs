namespace My_Redis;

public static class GeoScoreEncoder
{
    private const uint GridSize = 1u << 26;
    private const double MinLongitude = -180;
    private const double MaxLongitude = 180;
    private const double MinLatitude = -85.05112878;
    private const double MaxLatitude = 85.05112878;
    private const double EarthRadiusMeters = 6372797.560856;

    public static ulong Calculate(double longitude, double latitude)
    {
        var longitudeGrid = Normalize(longitude, MinLongitude, MaxLongitude);
        var latitudeGrid = Normalize(latitude, MinLatitude, MaxLatitude);

        return SpreadBits(latitudeGrid) | (SpreadBits(longitudeGrid) << 1);
    }

    public static (double Longitude, double Latitude) Decode(double score)
    {
        // geospatial score interleaves 26 latitude bits and 26 longitude bits
        // clamp nongeospatial scores so decoding cannot overflow the 52-bit grid
        var maxScore = (1UL << 52) - 1;
        var encoded = (ulong)Math.Clamp(Math.Truncate(score), 0d, maxScore);
        var latitudeGrid = CompactBits(encoded);
        var longitudeGrid = CompactBits(encoded >> 1);

        // return the center of the grid cell represented by the score
        var longitude = MinLongitude + (longitudeGrid + 0.5) *
            (MaxLongitude - MinLongitude) / GridSize;
        var latitude = MinLatitude + (latitudeGrid + 0.5) *
            (MaxLatitude - MinLatitude) / GridSize;

        return (longitude, latitude);
    }
    public static double DistanceMeters(double firstScore, double secondScore)
    {
        var first = Decode(firstScore);
        var second = Decode(secondScore);
        return DistanceMeters(first.Longitude, first.Latitude, second.Longitude, second.Latitude);
    }

    public static double DistanceMeters(
        double firstLongitude, double firstLatitude, double secondLongitude, double secondLatitude)
    {
        var firstLatitudeRadians = DegreesToRadians(firstLatitude);
        var secondLatitudeRadians = DegreesToRadians(secondLatitude);
        var latitudeDifference = secondLatitudeRadians - firstLatitudeRadians;
        var longitudeDifference = DegreesToRadians(secondLongitude - firstLongitude);

        var latitudeSin = Math.Sin(latitudeDifference / 2);
        var longitudeSin = Math.Sin(longitudeDifference / 2);
        var haversine = latitudeSin * latitudeSin +
            Math.Cos(firstLatitudeRadians) * Math.Cos(secondLatitudeRadians) * longitudeSin * longitudeSin;
        var centralAngle = 2 * Math.Atan2(Math.Sqrt(haversine), Math.Sqrt(1 - haversine));

        return EarthRadiusMeters * centralAngle;
    }

    public static bool TryGetDistanceUnitDivisor(string unit, out double divisor)
    {
        if (unit.Equal("m"))
            divisor = 1;
        else if (unit.Equal("km"))
            divisor = 1_000;
        else if (unit.Equal("mi"))
            divisor = 1_609.344;
        else if (unit.Equal("ft"))
            divisor = 0.3048;
        else
        {
            divisor = 0;
            return false;
        }

        return true;
    }
    private static double DegreesToRadians(double degrees) => degrees * Math.PI / 180;

    private static uint Normalize(double coordinate, double minimum, double maximum)
    {
        var normalized = GridSize * (coordinate - minimum) / (maximum - minimum);
        return (uint)Math.Min(Math.Truncate(normalized), GridSize - 1d);
    }

    private static ulong SpreadBits(uint value)
    {
        ulong spread = value;
        spread = (spread | (spread << 16)) & 0x0000FFFF0000FFFF;
        spread = (spread | (spread << 8)) & 0x00FF00FF00FF00FF;
        spread = (spread | (spread << 4)) & 0x0F0F0F0F0F0F0F0F;
        spread = (spread | (spread << 2)) & 0x3333333333333333;
        spread = (spread | (spread << 1)) & 0x5555555555555555;
        return spread;
    }
    private static uint CompactBits(ulong value)
    {
        value &= 0x5555555555555555;
        value = (value | (value >> 1)) & 0x3333333333333333;
        value = (value | (value >> 2)) & 0x0F0F0F0F0F0F0F0F;
        value = (value | (value >> 4)) & 0x00FF00FF00FF00FF;
        value = (value | (value >> 8)) & 0x0000FFFF0000FFFF;
        value = (value | (value >> 16)) & 0x00000000FFFFFFFF;
        return (uint)value;
    }
}
