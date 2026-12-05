using System.Net;
using My_Redis;

var port = 6379;
var isReplica = false;
string? masterHost = null;
int? masterPort = null;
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
    }
}

var store = new Store(isReplica, masterHost, masterPort);
var server = new Server(store, IPAddress.Any, port);
await server.RunAsync();
