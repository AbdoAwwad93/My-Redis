using System.Net.Sockets;
using System.Text;

namespace My_Redis;

public sealed class ReplicationManager
{
    private static readonly byte[] CrLf = [(byte)'\r', (byte)'\n'];
    private static readonly byte[] GetAckCommand = Encoding.ASCII.GetBytes(
        "*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n");
    private readonly object _sync = new();
    private readonly Dictionary<NetworkStream, ReplicaConnection> _replicas = new();
    private TaskCompletionSource<bool> _acknowledgementsChanged = CreateSignal();

    public void RegisterReplica(NetworkStream stream)
    {
        lock (_sync)
        {
            _replicas.TryAdd(stream, new ReplicaConnection(stream));
            PulseAcknowledgementWaiters();
        }
    }

    public void RemoveReplica(NetworkStream stream)
    {
        lock (_sync)
        {
            if (_replicas.Remove(stream))
                PulseAcknowledgementWaiters();
        }
    }

    public void RecordAcknowledgement(NetworkStream stream, long offset)
    {
        lock (_sync)
        {
            if (!_replicas.TryGetValue(stream, out var replica))
                return;

            replica.AcknowledgedOffset = Math.Max(replica.AcknowledgedOffset, offset);
            PulseAcknowledgementWaiters();
        }
    }

    public int ConnectedReplicaCount
    {
        get
        {
            lock (_sync)
                return _replicas.Count;
        }
    }

    public async Task PropagateCommandAsync(
        byte[][] arguments,
        Store store,
        ClientSession originatingSession)
    {
        var command = EncodeCommand(arguments);
        var offset = store.AdvanceMasterReplicationOffset(command.Length);
        originatingSession.RecordWriteReplicationOffset(offset);

        foreach (var replica in GetReplicaSnapshot())
        {
            await replica.WriteGate.WaitAsync();
            try
            {
                await replica.Stream.WriteAsync(command);
            }
            catch (IOException)
            {
                RemoveReplica(replica.Stream);
            }
            catch (SocketException)
            {
                RemoveReplica(replica.Stream);
            }
            catch (ObjectDisposedException)
            {
                RemoveReplica(replica.Stream);
            }
            finally
            {
                replica.WriteGate.Release();
            }
        }
    }

    public async Task<int> WaitForAcknowledgementsAsync(
        int requiredReplicas,
        int timeoutMilliseconds,
        long targetOffset)
    {
        if (targetOffset == 0)
            return ConnectedReplicaCount;

        if (requiredReplicas == 0)
            return CountAcknowledgedReplicas(targetOffset);

        foreach (var replica in GetReplicaSnapshot())
        {
            await replica.WriteGate.WaitAsync();
            try
            {
                await replica.Stream.WriteAsync(GetAckCommand);
            }
            catch (IOException)
            {
                RemoveReplica(replica.Stream);
            }
            catch (SocketException)
            {
                RemoveReplica(replica.Stream);
            }
            catch (ObjectDisposedException)
            {
                RemoveReplica(replica.Stream);
            }
            finally
            {
                replica.WriteGate.Release();
            }
        }

        var deadline = timeoutMilliseconds == 0
            ? (DateTimeOffset?)null
            : DateTimeOffset.UtcNow.AddMilliseconds(timeoutMilliseconds);

        while (true)
        {
            Task changedTask;
            int acknowledgedCount;
            lock (_sync)
            {
                acknowledgedCount = CountAcknowledgedReplicasLocked(targetOffset);
                if (acknowledgedCount >= requiredReplicas)
                    return acknowledgedCount;

                changedTask = _acknowledgementsChanged.Task;
            }

            if (deadline is null)
            {
                await changedTask;
                continue;
            }

            var remaining = deadline.Value - DateTimeOffset.UtcNow;
            if (remaining <= TimeSpan.Zero)
                return CountAcknowledgedReplicas(targetOffset);

            await Task.WhenAny(changedTask, Task.Delay(remaining));
        }
    }

    private int CountAcknowledgedReplicas(long targetOffset)
    {
        lock (_sync)
            return CountAcknowledgedReplicasLocked(targetOffset);
    }

    private int CountAcknowledgedReplicasLocked(long targetOffset) =>
        _replicas.Values.Count(replica => replica.AcknowledgedOffset >= targetOffset);

    private ReplicaConnection[] GetReplicaSnapshot()
    {
        lock (_sync)
            return _replicas.Values.ToArray();
    }

    private void PulseAcknowledgementWaiters()
    {
        var previousSignal = _acknowledgementsChanged;
        _acknowledgementsChanged = CreateSignal();
        previousSignal.TrySetResult(true);
    }

    private static TaskCompletionSource<bool> CreateSignal() =>
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static byte[] EncodeCommand(byte[][] arguments)
    {
        using var encodedCommand = new MemoryStream();
        WriteAscii(encodedCommand, $"*{arguments.Length}\r\n");
        foreach (var argument in arguments)
        {
            WriteAscii(encodedCommand, $"${argument.Length}\r\n");
            encodedCommand.Write(argument);
            encodedCommand.Write(CrLf);
        }

        return encodedCommand.ToArray();
    }

    private static void WriteAscii(Stream stream, string text) =>
        stream.Write(Encoding.ASCII.GetBytes(text));

    private sealed class ReplicaConnection(NetworkStream stream)
    {
        public NetworkStream Stream { get; } = stream;
        public SemaphoreSlim WriteGate { get; } = new(1, 1);
        public long AcknowledgedOffset { get; set; }
    }
}
