using System.Text;

namespace My_Redis;

public static class AofPersistence
{
    public static void Initialize(Store store)
    {
        if (!store.AppendOnly.Equal("yes"))
            return;

        var directory = Path.Combine(store.RdbDirectory, store.AppendDirectoryName);
        Directory.CreateDirectory(directory);

        var manifestPath = Path.Combine(directory, $"{store.AppendFilename}.manifest");
        if (!File.Exists(manifestPath))
        {
            var manifest = $"file {store.AppendFilename}.1.incr.aof seq 1 type i\n";
            File.WriteAllText(manifestPath, manifest, new UTF8Encoding(false));
        }

        var activeFile = GetActiveIncrementalFilePath(store);
        using var file = File.Open(activeFile, FileMode.OpenOrCreate, FileAccess.Write, FileShare.ReadWrite);
    }

    public static async Task AppendCommandAsync(byte[][] arguments, Store store)
    {
        if (!store.AppendOnly.Equal("yes"))
            return;

        var directory = Path.Combine(store.RdbDirectory, store.AppendDirectoryName);
        var manifestPath = Path.Combine(directory, $"{store.AppendFilename}.manifest");
        var activeFile = GetActiveIncrementalFilePath(store);
        var encodedCommand = EncodeCommand(arguments);

        await using var file = new FileStream(
            activeFile, FileMode.Append, FileAccess.Write, FileShare.ReadWrite,
            bufferSize: 4096, useAsync: true);
        await file.WriteAsync(encodedCommand);

        if (store.AppendFsync.Equals("always", StringComparison.OrdinalIgnoreCase))
        {
            await file.FlushAsync();
            file.Flush(flushToDisk: true);
        }
    }

    public static string GetActiveIncrementalFilePath(Store store)
    {
        var manifestPath = Path.Combine(store.RdbDirectory,store.AppendDirectoryName,
            $"{store.AppendFilename}.manifest");
        if (!File.Exists(manifestPath))
            throw new FileNotFoundException("AOF manifest was not found", manifestPath);

        var activeFileName = File.ReadLines(manifestPath)
            .Select(line => line.Split(' ', StringSplitOptions.RemoveEmptyEntries))
            .Where(parts => parts.Length >= 6 &&
                            parts[0].Equal("file") &&
                            parts[4].Equal("type") &&
                            parts[5].Equal("i"))
            .Select(parts => parts[1])
            .LastOrDefault();

        if (activeFileName is null)
            throw new InvalidDataException("AOF manifest does not contain an incremental file entry");

        return Path.Combine(store.RdbDirectory, store.AppendDirectoryName, activeFileName);
    }

    private static byte[] EncodeCommand(byte[][] arguments)
    {
        using var encoded = new MemoryStream();
        WriteAscii(encoded, $"*{arguments.Length}\r\n");

        foreach (var argument in arguments)
        {
            WriteAscii(encoded, $"${argument.Length}\r\n");
            encoded.Write(argument);
            WriteAscii(encoded, "\r\n");
        }

        return encoded.ToArray();
    }

    private static void WriteAscii(Stream stream, string value) =>
        stream.Write(Encoding.ASCII.GetBytes(value));
}
