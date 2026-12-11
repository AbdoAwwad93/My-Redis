using System.Net;
using My_Redis;

var port = 6379;
var isReplica = false;
string? masterHost = null;
int? masterPort = null;
var rdbDirectory = Directory.GetCurrentDirectory();
var rdbFilename = "dump.rdb";
var appendOnly = "no";
var appendDirectoryName = "appendonlydir";
var appendFilename = "appendonly.aof";
var appendFsync = "everysec";
for (var i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--port":
            if (i + 1 >= args.Length || !int.TryParse(args[i + 1], out port) || port is < 1 or > 65535)
                throw new ArgumentException("--port must be followed by a valid port number");
            i++;
            break;
        case "--replicaof":
            if (i + 1 >= args.Length)
                throw new ArgumentException("--replicaof must be followed by a master address");
            isReplica = true;
            var masterAddress = args[++i].Split(' ', StringSplitOptions.RemoveEmptyEntries);
            if (masterAddress.Length != 2 ||
                !int.TryParse(masterAddress[1], out var parsedMasterPort) ||
                parsedMasterPort is < 1 or > 65535)
            {
                throw new ArgumentException("--replicaof must be followed by a master host and port");
            }

            masterHost = masterAddress[0];
            masterPort = parsedMasterPort;
            break;
        case "--dir":
            if (i + 1 >= args.Length)
                throw new ArgumentException("--dir must be followed by a directory path");
            rdbDirectory = args[++i];
            break;
        case "--dbfilename":
            if (i + 1 >= args.Length)
                throw new ArgumentException("--dbfilename must be followed by a filename");
            rdbFilename = args[++i];
            break;
        case "--appendonly":
            if (i + 1 >= args.Length)
                throw new ArgumentException("--appendonly must be followed by a value");
            appendOnly = args[++i];
            break;
        case "--appenddirname":
            if (i + 1 >= args.Length)
                throw new ArgumentException("--appenddirname must be followed by a directory name");
            appendDirectoryName = args[++i];
            break;
        case "--appendfilename":
            if (i + 1 >= args.Length)
                throw new ArgumentException("--appendfilename must be followed by a filename");
            appendFilename = args[++i];
            break;
        case "--appendfsync":
            if (i + 1 >= args.Length)
                throw new ArgumentException("--appendfsync must be followed by a value");
            appendFsync = args[++i];
            break;
    }
}

var store = new Store(
    isReplica, masterHost, masterPort, rdbDirectory, rdbFilename,
    appendOnly, appendDirectoryName, appendFilename, appendFsync);

AofPersistence.Initialize(store);

RdbLoader.Load(store);
var server = new Server(store, IPAddress.Any, port);
await server.RunAsync();
