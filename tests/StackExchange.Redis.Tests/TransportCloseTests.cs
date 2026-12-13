using System;
using System.IO;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using RESPite.Transports;
using StackExchange.Redis.Configuration;
using Xunit;

namespace StackExchange.Redis.Tests;

[RunPerProtocol]
public class TransportCloseTests(ITestOutputHelper output)
{
    [Fact]
    public async Task PeerCloseFailsOutstandingCommandsAndRaisesConnectionFailed()
    {
        using var server = new InProcessTestServer(output);
        var tunnel = new StreamTransportTunnel(server.Tunnel);
        var config = server.GetClientConfig(withPubSub: false, defaultOnly: true);
        config.Tunnel = tunnel;

        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        var failed = new TaskCompletionSource<ConnectionFailedEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);
        conn.ConnectionFailed += (_, e) => failed.TrySetResult(e);

        var db = conn.GetDatabase();
        await db.PingAsync();

        // The next command is written to the transport but never reaches the server, so it is still
        // awaiting its reply when the server closes the connection.
        var transport = tunnel.Interactive!;
        transport.DropWrites();
        var pending = db.PingAsync();
        await transport.Dropped.WaitAsync(TimeSpan.FromSeconds(5));
        transport.CloseAsIfByPeer();

        var ex = await Assert.ThrowsAsync<RedisConnectionException>(() => pending);
        Assert.Equal(ConnectionFailureType.SocketClosed, ex.FailureType);

        var args = await failed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(ConnectionFailureType.SocketClosed, args.FailureType);
    }

    [Fact]
    public async Task HandshakeTimeoutShutdown_DoesNotHoldWrittenAwaitingResponseLock()
    {
        using var server = new InProcessTestServer(output);
        PhysicalConnection? physicalRef = null;
        ConnectionMultiplexer? muxRef = null;
        var shutdownEntered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var tunnel = new StreamTransportTunnel(
            server.Tunnel,
            onDropWrite: () =>
            {
                var mux = Volatile.Read(ref muxRef);
                if (mux is null) return;
                var phys = mux.GetServerSnapshot()[0].GetBridge(ConnectionType.Interactive, create: false)?.Physical;
                if (phys is not null) Volatile.Write(ref physicalRef, phys);
            },
            onDispose: () =>
            {
                var phys = Volatile.Read(ref physicalRef);
                if (phys is null || shutdownEntered.Task.IsCompleted) return;
                if (Environment.StackTrace.IndexOf(nameof(PhysicalConnection.OnBridgeHeartbeat), StringComparison.Ordinal) < 0) return;
                // PhysicalConnection.GetCounters acquires lock (_writtenAwaitingResponse). If OnBridgeHeartbeat
                // invoked Shutdown() while still holding that lock, a worker thread calling GetCounters blocks
                // until DisposeAsync() returns — proving the lock-order inversion.
                bool acquiredOnOtherThread = Task.Run(() => phys.GetCounters(new ConnectionCounters(ConnectionType.Interactive))).Wait(TimeSpan.FromMilliseconds(250));
                shutdownEntered.TrySetResult(acquiredOnOtherThread);
            });

        var config = server.GetClientConfig(withPubSub: false, defaultOnly: true);
        config.Tunnel = tunnel;
        config.ConnectTimeout = 1000;
        config.AsyncTimeout = 100;
        config.HeartbeatInterval = TimeSpan.FromMilliseconds(50);

        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        Volatile.Write(ref muxRef, conn);

        // Force a reconnect whose handshake writes are dropped so OnBridgeHeartbeat times out
        // the handshake completion message and invokes Shutdown(ConnectionFailureType.UnableToConnect).
        tunnel.DropWritesOnNextConnect = true;
        tunnel.Interactive!.CloseAsIfByPeer();

        var completed = await Task.WhenAny(shutdownEntered.Task, Task.Delay(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken));
        Assert.Same(shutdownEntered.Task, completed);
        bool acquiredWithoutDeadlock = await shutdownEntered.Task;
        Assert.True(acquiredWithoutDeadlock, "PhysicalConnection.OnBridgeHeartbeat invoked Shutdown() while holding _writtenAwaitingResponse lock.");
    }

    /// <summary>Connects through the in-process server's tunnel, but hands the client a <see cref="DuplexTransport"/>
    /// over that stream instead of the stream itself.</summary>
    private sealed class StreamTransportTunnel(Tunnel inner, Action? onDropWrite = null, Action? onDispose = null) : Tunnel
    {
        public StreamTransport? Interactive { get; private set; }
        public volatile bool DropWritesOnNextConnect;

        public override async ValueTask<DuplexTransport?> ConnectTransportAsync(
            EndPoint endpoint, ConnectionType connectionType, TlsOptions tls, CancellationToken cancellationToken)
        {
            var stream = await inner.BeforeAuthenticateAsync(endpoint, connectionType, null, cancellationToken)
                ?? throw new InvalidOperationException($"No in-process node at {endpoint}");
            var transport = new StreamTransport(stream, DropWritesOnNextConnect, onDropWrite, onDispose);
            if (connectionType == ConnectionType.Interactive) Interactive = transport;
            return transport;
        }
    }

    /// <summary>A transport over a stream, with two levers for the test: drop what is written, and close the way
    /// a transport does when its peer goes away - <see cref="TransportReceiver.OnClosed"/> with no fault.</summary>
    private sealed class StreamTransport(Stream stream, bool dropWritesInitially = false, Action? onDropWrite = null, Action? onDispose = null) : DuplexTransport
    {
        private readonly CancellationTokenSource _peerClosed = new();
        private readonly TaskCompletionSource<bool> _dropped = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private byte[] _staged = new byte[1024];
        private int _stagedCount, _closed;
        private volatile bool _dropWrites = dropWritesInitially;
        private TransportReceiver? _receiver;

        public Task<bool> Dropped => _dropped.Task;

        public void DropWrites() => _dropWrites = true;

        public void CloseAsIfByPeer() => _peerClosed.Cancel();

        public override Memory<byte> GetMemory(int sizeHint = 0) => Reserve(sizeHint).AsMemory(_stagedCount);

        public override void Advance(int count) => _stagedCount += count;

        public override bool Flush()
        {
            if (Volatile.Read(ref _closed) != 0)
            {
                _stagedCount = 0;
                return false;
            }

            if (_stagedCount != 0)
            {
                if (_dropWrites)
                {
                    onDropWrite?.Invoke();
                    _dropped.TrySetResult(true);
                }
                else
                {
                    stream.Write(_staged, 0, _stagedCount);
                    stream.Flush();
                }
                _stagedCount = 0;
            }
            return true;
        }

        public override void Start(TransportReceiver receiver)
        {
            _receiver = receiver;
            _ = Task.Run(ReceiveAsync);
        }

        public override ValueTask DisposeAsync()
        {
            onDispose?.Invoke();
            _peerClosed.Cancel();
            return default;
        }

        private async Task ReceiveAsync()
        {
            var buffer = new byte[4096];
            Exception? fault = null;
            try
            {
                while (true)
                {
                    int read = await stream.ReadAsync(buffer, 0, buffer.Length, _peerClosed.Token);
                    if (read <= 0 || !_receiver!.OnReceived(new ReadOnlySpan<byte>(buffer, 0, read))) break;
                    _receiver.OnBatchEnd();
                }
            }
            catch (OperationCanceledException) when (_peerClosed.IsCancellationRequested)
            {
                // a clean close, as when the server ends the connection
            }
            catch (Exception ex)
            {
                fault = ex;
            }

            Volatile.Write(ref _closed, 1);
            stream.Dispose();
            _receiver!.OnClosed(fault);
        }

        private byte[] Reserve(int sizeHint)
        {
            int needed = _stagedCount + Math.Max(sizeHint, 1);
            if (needed > _staged.Length) Array.Resize(ref _staged, Math.Max(needed, _staged.Length * 2));
            return _staged;
        }
    }
}
