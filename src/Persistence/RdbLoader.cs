using System.Buffers.Binary;
using System.Text;

namespace My_Redis;

public static class RdbLoader
{
    public static void Load(Store store)
    {
        var path = Path.Combine(store.RdbDirectory, store.RdbFilename);
        if (!File.Exists(path))
            return;

        var reader = new Reader(File.ReadAllBytes(path));
        reader.LoadInto(store);
    }

    private sealed class Reader(byte[] data)
    {
        private int _position;

        public void LoadInto(Store store)
        {
            if (data.Length < 9 || Encoding.ASCII.GetString(data, 0, 5) != "REDIS")
                throw new InvalidDataException("Invalid RDB header");

            _position = 9; // "REDIS" plus the four-byte version.
            long? expiresAtMilliseconds = null;

            while (_position < data.Length)
            {
                var opcode = ReadByte();
                switch (opcode)
                {
                    case 0xFF: // EOF; the checksum after this is not needed to read keys.
                        return;
                    case 0xFA: // AUX metadata: name and value.
                        _ = ReadString();
                        _ = ReadString();
                        break;
                    case 0xFE: // SELECTDB
                        _ = ReadSize();
                        break;
                    case 0xFB: // RESIZEDB
                        _ = ReadSize();
                        _ = ReadSize();
                        break;
                    case 0xFC: // Millisecond expiry for the next key.
                        expiresAtMilliseconds = checked((long)ReadUInt64LittleEndian());
                        break;
                    case 0xFD: // Second expiry for the next key.
                        expiresAtMilliseconds = (long)ReadUInt32LittleEndian() * 1000;
                        break;
                    case 0xF8: // IDLE metadata for the next key.
                        _ = ReadSize();
                        break;
                    case 0xF9: // FREQ metadata for the next key.
                        _ = ReadByte();
                        break;
                    default:
                        var key = ReadStringAfterType(opcode, out var value);
                        if (expiresAtMilliseconds is null ||
                            expiresAtMilliseconds > DateTimeOffset.UtcNow.ToUnixTimeMilliseconds())
                        {
                            store.SetKey(key, value, expiresAtMilliseconds);
                        }

                        expiresAtMilliseconds = null;
                        break;
                }
            }

            throw new InvalidDataException("RDB file ended before the EOF opcode");
        }

        private string ReadStringAfterType(byte valueType, out string value)
        {
            var key = ReadString();
            if (valueType != 0)
                throw new InvalidDataException($"Unsupported RDB value type: {valueType}");

            value = ReadString();
            return key;
        }

        private string ReadString()
        {
            var (length, encoding) = ReadLength();
            if (encoding is not null)
            {
                return encoding.Value switch
                {
                    0 => ((sbyte)ReadByte()).ToString(),
                    1 => BinaryPrimitives.ReadInt16LittleEndian(ReadBytes(2)).ToString(),
                    2 => BinaryPrimitives.ReadInt32LittleEndian(ReadBytes(4)).ToString(),
                    3 => throw new InvalidDataException("LZF-compressed RDB strings are not supported"),
                    _ => throw new InvalidDataException("Unknown RDB string encoding")
                };
            }

            if (length > int.MaxValue)
                throw new InvalidDataException("RDB string is too large");

            return Encoding.UTF8.GetString(ReadBytes((int)length));
        }

        private ulong ReadSize()
        {
            var (length, encoding) = ReadLength();
            if (encoding is not null)
                throw new InvalidDataException("RDB size uses a string encoding");
            return length;
        }

        private (ulong Length, int? Encoding) ReadLength()
        {
            var first = ReadByte();
            return (first >> 6) switch
            {
                0 => ((ulong)(first & 0x3F), null),
                1 => ((ulong)(((first & 0x3F) << 8) | ReadByte()), null),
                2 => ((ulong)ReadUInt32BigEndian(), null),
                _ => (0, first & 0x3F)
            };
        }

        private byte ReadByte()
        {
            if (_position >= data.Length)
                throw new EndOfStreamException("Unexpected end of RDB file");
            return data[_position++];
        }

        private byte[] ReadBytes(int length)
        {
            if (length < 0 || length > data.Length - _position)
                throw new EndOfStreamException("Unexpected end of RDB file");

            var bytes = data.AsSpan(_position, length).ToArray();
            _position += length;
            return bytes;
        }

        private uint ReadUInt32LittleEndian() =>
            BinaryPrimitives.ReadUInt32LittleEndian(ReadBytes(sizeof(uint)));

        private uint ReadUInt32BigEndian() =>
            BinaryPrimitives.ReadUInt32BigEndian(ReadBytes(sizeof(uint)));

        private ulong ReadUInt64LittleEndian() =>
            BinaryPrimitives.ReadUInt64LittleEndian(ReadBytes(sizeof(ulong)));
    }
}
