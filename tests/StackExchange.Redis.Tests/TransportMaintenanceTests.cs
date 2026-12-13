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
        var tunnel = new RecordingTransportTunnel(server.Tunnel, () => null);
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
        var config = Config(server, new RecordingTransportTunnel(server.Tunnel, () => remote));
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

    [Fact]
    public async Task ATransportWhoseAddressThrowsIsTreatedAsReportingNone()
    {
        using var server = new InProcessTestServer(log);
        var config = Config(server, new RecordingTransportTunnel(server.Tunnel, () => throw new InvalidOperationException("transport bug")));
        config.MaintenanceMovingEndpointType = MaintenanceEndpointType.Auto;

        // the address is read during the handshake: a throwing getter must not fail the connection
        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        await conn.GetDatabase().PingAsync();

        string? sent = null;
        server.ForAllClients(c =>
        {
            if (c.MaintenanceNotifications) sent = c.MovingEndpointType;
        });
        Assert.Equal("none", sent);
    }

    [Theory]
    // the name has moved on: replace the connection now
    [InlineData("10.0.0.5", "10.0.0.6", "now resolves to 10.0.0.6")]
    // the same address in IPv4-mapped IPv6 form has not moved: without normalising, the first look would wrongly
    // conclude that it had, and reconnect to the node being retired
    [InlineData("::ffff:10.0.0.5", "10.0.0.5", "still resolved only to 10.0.0.5")]
    public async Task TheHandoffComparesDnsWithTheAddressTheTransportReports(string reported, string resolves, string expectedOutcome)
    {
        using var server = new InProcessTestServer(log);
        var config = Config(server, new RecordingTransportTunnel(
            server.Tunnel, () => new IPEndPoint(IPAddress.Parse(reported), 6379), routeTo: server.DefaultEndPoint));
        // a name, and no successor in the MOVING: the handoff decides by re-resolving the name
        var name = new DnsEndPoint("node.test", ((IPEndPoint)server.DefaultEndPoint).Port);
        config.EndPoints.Clear();
        config.EndPoints.Add(name);

        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        conn.AddressResolver = (_, _) => Task.FromResult(new[] { IPAddress.Parse(resolves) });
        var endpoint = ((IInternalConnectionMultiplexer)conn).GetServerEndPoint(name);
        Assert.NotNull(endpoint);

        server.SendMoving(null, timeSeconds: 2, newEndpoint: null, sequenceId: 0);

        Assert.True(
            await Poll.UntilAsync(() => endpoint.LastHandoffOutcome is not null, timeoutMilliseconds: 15_000),
            "the handoff should have decided");
        log.WriteLine($"{reported} vs {resolves}: {endpoint.LastHandoffOutcome}");
        Assert.Contains(expectedOutcome, endpoint.LastHandoffOutcome);
    }

    [Fact]
    public async Task LoggingTunnelForwardsTheDialTargetAndTheReportedAddress()
    {
        using var server = new InProcessTestServer(log);
        var recording = new RecordingTransportTunnel(server.Tunnel, () => new IPEndPoint(IPAddress.Parse("10.0.0.5"), 6379));
        var config = Config(server, recording);
        config.Tunnel = new NullLoggingTunnel(config, recording);
        config.MaintenanceMovingEndpointType = MaintenanceEndpointType.Auto;

        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);

        // the address reached the classification through the logging wrapper
        string? sent = null;
        server.ForAllClients(c =>
        {
            if (c.MaintenanceNotifications) sent = c.MovingEndpointType;
        });
        Assert.Equal("internal-ip", sent);

        // and the dial target reached the wrapped tunnel
        var successor = new IPEndPoint(IPAddress.Parse("127.0.0.9"), 6380);
        server.SendMoving(null, timeSeconds: 2, newEndpoint: successor, sequenceId: 0);
        Assert.True(
            await Poll.UntilAsync(() => recording.Dials.Any(d => Equals(d.ConnectTo, successor)), timeoutMilliseconds: 15_000),
            "the wrapped tunnel should have been told the named successor");
    }

    /// <summary>A <see cref="LoggingTunnel"/> that wraps transports in its logging transport, writing nowhere.</summary>
#pragma warning disable CS0618 // LoggingTunnel is marked experimental; this test covers its forwarding
    private sealed class NullLoggingTunnel(ConfigurationOptions options, Tunnel tail) : LoggingTunnel(options, tail)
#pragma warning restore CS0618
    {
        protected override Stream Log(Stream stream, EndPoint endpoint, ConnectionType connectionType) => stream;

        protected override DuplexTransport Log(DuplexTransport transport, EndPoint endpoint, ConnectionType connectionType)
            => new LoggingDuplexTransport(transport, Stream.Null, Stream.Null);
    }

    /// <summary>Connects through the in-process server's tunnel, handing the client a <see cref="DuplexTransport"/> over
    /// that stream, and records every dial. With <paramref name="routeTo"/>, every dial reaches that node, so a
    /// configured name the server does not know (a <see cref="DnsEndPoint"/>) still connects.</summary>
    private sealed class RecordingTransportTunnel(Tunnel inner, Func<EndPoint?> remoteEndPoint, EndPoint? routeTo = null) : Tunnel
    {
        public ConcurrentQueue<(EndPoint Endpoint, EndPoint ConnectTo, ConnectionType ConnectionType)> Dials { get; } = new();

        public override async ValueTask<DuplexTransport?> ConnectTransportAsync(
            EndPoint endpoint, EndPoint connectTo, ConnectionType connectionType, TlsOptions tls, CancellationToken cancellationToken)
        {
            Dials.Enqueue((endpoint, connectTo, connectionType));
            var node = routeTo ?? endpoint;
            var stream = await inner.BeforeAuthenticateAsync(node, connectionType, null, cancellationToken)
                ?? throw new InvalidOperationException($"No in-process node at {node}");
            return new StreamTransport(stream, remoteEndPoint);
        }
    }

    /// <summary>A minimal transport over a stream, reporting the given remote endpoint.</summary>
    private sealed class StreamTransport(Stream stream, Func<EndPoint?> remoteEndPoint) : DuplexTransport
    {
        private readonly CancellationTokenSource _closing = new();
        private byte[] _staged = new byte[1024];
        private int _stagedCount, _closed, _started;
        private TransportReceiver? _receiver;

        public override EndPoint? RemoteEndPoint => remoteEndPoint();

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
            Volatile.Write(ref _started, 1);
            _ = Task.Run(ReceiveAsync);
        }

        public override ValueTask DisposeAsync()
        {
            try
            {
                _closing.Cancel();
            }
            catch (ObjectDisposedException)
            {
                // the receive loop has already ended and disposed it
            }
            // once started, the receive loop disposes the source when it no longer uses it
            if (Volatile.Read(ref _started) == 0) _closing.Dispose();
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
            _closing.Dispose();
            _receiver!.OnClosed(fault);
        }
    }
}
