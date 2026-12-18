namespace My_Redis;

public static class GeoScoreEncoder
{
    private const uint GridSize = 1u << 26;
    private const double MinLongitude = -180;
    private const double MaxLongitude = 180;
    private const double MinLatitude = -85.05112878;
    private const double MaxLatitude = 85.05112878;

    public static ulong Calculate(double longitude, double latitude)
    {
        var longitudeGrid = Normalize(longitude, MinLongitude, MaxLongitude);
        var latitudeGrid = Normalize(latitude, MinLatitude, MaxLatitude);

        return SpreadBits(latitudeGrid) | (SpreadBits(longitudeGrid) << 1);
    }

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
}
