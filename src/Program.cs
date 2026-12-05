using System.Net;
using My_Redis;

var port = 6379;
for (var i = 0; i < args.Length; i++)
{
    if (args[i] != "--port")
        continue;

    if (i + 1 >= args.Length || !int.TryParse(args[i + 1], out port) || port is < 1 or > 65535)
        throw new ArgumentException("--port must be followed by a valid port number");

    i++;
}

var store = new Store();
var server = new Server(store, IPAddress.Any, port);
await server.RunAsync();
