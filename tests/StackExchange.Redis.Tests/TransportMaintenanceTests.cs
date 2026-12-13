using System;
using System.Collections.Concurrent;
using System.IO;
using System.Linq;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using RESPite.Transports;
using StackExchange.Redis.Configuration;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// Server maintenance with a tunnel-supplied <see cref="DuplexTransport"/>: the transport is told where a handoff
/// should go, and the address it reports is what the library classifies and compares, as the socket's is on the
/// socket path.
/// </summary>
public class TransportMaintenanceTests(ITestOutputHelper log)
{
    private static ConfigurationOptions Config(InProcessTestServer server, RecordingTransportTunnel tunnel)
    {
        var config = server.GetClientConfig(defaultOnly: true);
        config.Protocol = RedisProtocol.Resp3;
        config.MaintenanceNotifications = MaintenanceNotificationMode.Enabled; // must be live, or the test is vacuous
        config.Tunnel = tunnel;
        return config;
    }

    [Fact]
    public async Task AHandoffTargetIsPassedToTheTransportTunnel()
    {
        using var server = new InProcessTestServer(log);
        var tunnel = new RecordingTransportTunnel(server.Tunnel, remoteEndPoint: null);
        await using var conn = await ConnectionMultiplexer.ConnectAsync(Config(server, tunnel));
        var first = Assert.Single(tunnel.Dials, d => d.ConnectionType == ConnectionType.Interactive);
        Assert.Equal(first.Endpoint, first.ConnectTo); // no handoff yet: dial the endpoint itself

        // a *different* address, so the handoff target is distinguishable from the endpoint
        var successor = new IPEndPoint(IPAddress.Parse("127.0.0.9"), 6380);
        server.SendMoving(null, timeSeconds: 2, newEndpoint: successor, sequenceId: 0);

        // the replacement connection is dialled at the successor, under the same logical endpoint (the in-process
        // tunnel routes by endpoint, so it still reaches this server)
        Assert.True(
            await Poll.UntilAsync(() => tunnel.Dials.Any(d => Equals(d.ConnectTo, successor)), timeoutMilliseconds: 15_000),
            "the replacement should have been dialled at the named successor");
        var handoff = tunnel.Dials.First(d => Equals(d.ConnectTo, successor));
        log.WriteLine($"handoff dial: {Format.ToString(handoff.Endpoint)} -> {Format.ToString(handoff.ConnectTo)}");
        Assert.Equal(first.Endpoint, handoff.Endpoint);
    }

    [Theory]
    [InlineData(null, "none")] // nothing reported: nothing to classify, as before
    [InlineData("10.0.0.5", "internal-ip")]
    [InlineData("203.0.113.5", "external-ip")]
    public async Task AutoMovingEndpointTypeClassifiesTheAddressTheTransportReports(string? reported, string expected)
    {
        using var server = new InProcessTestServer(log);
        var remote = reported is null ? null : new IPEndPoint(IPAddress.Parse(reported), 6379);
        var config = Config(server, new RecordingTransportTunnel(server.Tunnel, remote));
        config.MaintenanceMovingEndpointType = MaintenanceEndpointType.Auto;

        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);

        string? sent = null;
        server.ForAllClients(c =>
        {
            if (c.MaintenanceNotifications) sent = c.MovingEndpointType;
        });
        log.WriteLine($"{reported ?? "(no address)"} -> moving-endpoint-type: {sent ?? "(none sent)"}");
        Assert.Equal(expected, sent);
    }

    /// <summary>Connects through the in-process server's tunnel, handing the client a <see cref="DuplexTransport"/> over
    /// that stream, and records every dial.</summary>
    private sealed class RecordingTransportTunnel(Tunnel inner, EndPoint? remoteEndPoint) : Tunnel
    {
        public ConcurrentQueue<(EndPoint Endpoint, EndPoint ConnectTo, ConnectionType ConnectionType)> Dials { get; } = new();

        public override async ValueTask<DuplexTransport?> ConnectTransportAsync(
            EndPoint endpoint, EndPoint connectTo, ConnectionType connectionType, TlsOptions tls, CancellationToken cancellationToken)
        {
            Dials.Enqueue((endpoint, connectTo, connectionType));
            var stream = await inner.BeforeAuthenticateAsync(endpoint, connectionType, null, cancellationToken)
                ?? throw new InvalidOperationException($"No in-process node at {endpoint}");
            return new StreamTransport(stream, remoteEndPoint);
        }
    }

    /// <summary>A minimal transport over a stream, reporting the given remote endpoint.</summary>
    private sealed class StreamTransport(Stream stream, EndPoint? remoteEndPoint) : DuplexTransport
    {
        private readonly CancellationTokenSource _closing = new();
        private byte[] _staged = new byte[1024];
        private int _stagedCount, _closed;
        private TransportReceiver? _receiver;

        public override EndPoint? RemoteEndPoint => remoteEndPoint;

        public override Memory<byte> GetMemory(int sizeHint = 0)
        {
            int needed = _stagedCount + Math.Max(sizeHint, 1);
            if (needed > _staged.Length) Array.Resize(ref _staged, Math.Max(needed, _staged.Length * 2));
            return _staged.AsMemory(_stagedCount);
        }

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
                stream.Write(_staged, 0, _stagedCount);
                stream.Flush();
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
            _closing.Cancel();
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
                    int read = await stream.ReadAsync(buffer, 0, buffer.Length, _closing.Token);
                    if (read <= 0 || !_receiver!.OnReceived(new ReadOnlySpan<byte>(buffer, 0, read))) break;
                    _receiver.OnBatchEnd();
                }
            }
            catch (OperationCanceledException) when (_closing.IsCancellationRequested)
            {
                // closed by us
            }
            catch (Exception ex)
            {
                fault = ex;
            }

            Volatile.Write(ref _closed, 1);
            stream.Dispose();
            _receiver!.OnClosed(fault);
        }
    }
}
