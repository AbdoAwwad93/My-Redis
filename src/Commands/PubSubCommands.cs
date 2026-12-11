using System.Text;
using My_Redis.src.Helper;

namespace My_Redis.Commands;

public sealed class SubscribeCommand : ICommandHandler
{
    public string Name => "SUBSCRIBE";

    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length < 2)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'subscribe' command"));
            return;
        }

        var response = new StringBuilder();
        foreach (var channelArgument in arguments.Skip(1))
        {
            var channel = Helper.Decode(channelArgument);
            var subscriptionCount = context.Store.Subscribe(context.Session, channel);

            response.Append("*3\r\n");
            RespWriter.AppendBulkString(response, "subscribe");
            RespWriter.AppendBulkString(response, channel);
            response.Append(':').Append(subscriptionCount).Append("\r\n");
        }

        await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
    }
}
public sealed class UnsubscribeCommand : ICommandHandler
{
    public string Name => "UNSUBSCRIBE";
    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        var channels = arguments.Length == 1
            ? context.Session.GetSubscribedChannels()
            : arguments.Skip(1).Select(Helper.Decode).ToArray();

        var response = new StringBuilder();
        if (channels.Length == 0)
        {
            response.Append("*3\r\n");
            RespWriter.AppendBulkString(response, "unsubscribe");
            response.Append("$-1\r\n");
            response.Append(":0\r\n");
        }
        else
        {
            foreach (var channel in channels)
            {
                var subscriptionCount = context.Store.Unsubscribe(context.Session, channel);
                response.Append("*3\r\n");
                RespWriter.AppendBulkString(response, "unsubscribe");
                RespWriter.AppendBulkString(response, channel);
                response.Append(':').Append(subscriptionCount).Append("\r\n");
            }
        }

        await context.Stream.WriteAsync(RespWriter.Encode(response.ToString()));
    }
}
public sealed class PublishCommand : ICommandHandler
{
    public string Name => "PUBLISH";
    public async Task ExecuteAsync(byte[][] arguments, CommandContext context)
    {
        if (arguments.Length != 3)
        {
            await context.Stream.WriteAsync(RespWriter.Error("wrong number of arguments for 'publish' command"));
            return;
        }

        var channel = Helper.Decode(arguments[1]);
        var subscribers = context.Store.GetSubscribers(channel);
        var message = new StringBuilder("*3\r\n");
        RespWriter.AppendBulkString(message, "message");
        RespWriter.AppendBulkString(message, channel);
        RespWriter.AppendBulkString(message, Helper.Decode(arguments[2]));
        var encodedMessage = RespWriter.Encode(message.ToString());

        foreach (var subscriber in subscribers)
        {
            try
            {
                await subscriber.SendPubMessageAsync(encodedMessage);
            }
            catch (IOException)
            {
                context.Store.RemoveSubscriptions(subscriber);
            }
            catch (ObjectDisposedException)
            {
                context.Store.RemoveSubscriptions(subscriber);
            }
        }

        await context.Stream.WriteAsync(RespWriter.Encode($":{subscribers.Length}\r\n"));
    }
}
