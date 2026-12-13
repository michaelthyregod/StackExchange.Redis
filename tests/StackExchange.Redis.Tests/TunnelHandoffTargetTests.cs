using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using StackExchange.Redis.Configuration;
using StackExchange.Redis.Maintenance;
using Xunit;

namespace StackExchange.Redis.Tests;

/// <summary>
/// A tunnel is told where the library would dial (<c>connectTo</c>) as well as the logical endpoint, so that after a
/// <c>MOVING</c> that names a replacement, a tunnel - an HTTP proxy in particular - goes there too, rather than back to
/// the node being retired.
/// </summary>
public class TunnelHandoffTargetTests(ITestOutputHelper log)
{
    private static readonly EndPoint Logical = new DnsEndPoint("redis.example", 6379);
    private static readonly EndPoint Successor = new IPEndPoint(IPAddress.Parse("127.0.0.9"), 6380);

    private sealed class PassThroughTunnel : Tunnel { }

    private sealed class AnsweringTunnel(EndPoint? answer, bool async = false) : Tunnel
    {
        public override async ValueTask<EndPoint?> GetSocketConnectEndpointAsync(EndPoint endpoint, CancellationToken cancellationToken)
        {
            if (async) await Task.Yield();
            return answer;
        }
    }

    private sealed class EchoTunnel(bool async) : Tunnel
    {
        // answers "the endpoint you gave me", as the base does, but not synchronously when asked not to be
        public override async ValueTask<EndPoint?> GetSocketConnectEndpointAsync(EndPoint endpoint, CancellationToken cancellationToken)
        {
            if (async) await Task.Yield();
            return endpoint;
        }
    }

    [Fact]
    public async Task APassThroughTunnelDialsConnectTo()
    {
        // the base answers "the endpoint", which means "what the library would dial" - so, after a MOVING, the successor
        Assert.Same(Successor, await new PassThroughTunnel().GetSocketConnectEndpointAsync(Logical, Successor, CancellationToken.None));
        Assert.Same(Logical, await new PassThroughTunnel().GetSocketConnectEndpointAsync(Logical, Logical, CancellationToken.None));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ATunnelThatAnswersTheEndpointDialsConnectTo(bool async)
        => Assert.Same(Successor, await new EchoTunnel(async).GetSocketConnectEndpointAsync(Logical, Successor, CancellationToken.None));

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task AnyOtherAnswerIsKept(bool async)
    {
        var proxy = new IPEndPoint(IPAddress.Loopback, 3128);
        Assert.Same(proxy, await new AnsweringTunnel(proxy, async).GetSocketConnectEndpointAsync(Logical, Successor, CancellationToken.None));
        Assert.Null(await new AnsweringTunnel(null, async).GetSocketConnectEndpointAsync(Logical, Successor, CancellationToken.None)); // no socket
    }

    [Fact]
    public async Task AnHttpProxyDialsItselfAndAsksForConnectTo()
    {
        using var proxy = new FakeConnectProxy();
        var tunnel = Tunnel.HttpProxy(proxy.EndPoint);

        // the socket goes to the proxy whatever connectTo is...
        Assert.Equal(proxy.EndPoint, await tunnel.GetSocketConnectEndpointAsync(Logical, Successor, CancellationToken.None));

        // ...and the proxy is asked for connectTo, not for the logical endpoint
        using (var socket = await proxy.ConnectAsync())
        {
            var stream = await tunnel.BeforeAuthenticateAsync(Logical, Successor, ConnectionType.Interactive, socket, CancellationToken.None);
            Assert.Null(stream); // the library wraps the socket itself
        }
        Assert.Equal("CONNECT 127.0.0.9:6380 HTTP/1.1", await proxy.NextRequestLineAsync());

        // the older overload still asks for the endpoint it is given, as it always has
        using (var socket = await proxy.ConnectAsync())
        {
            await tunnel.BeforeAuthenticateAsync(Logical, ConnectionType.Interactive, socket, CancellationToken.None);
        }
        Assert.Equal("CONNECT redis.example:6379 HTTP/1.1", await proxy.NextRequestLineAsync());
    }

    private sealed class RecordingTunnel(Tunnel? inner = null) : Tunnel
    {
        private readonly List<(EndPoint Endpoint, EndPoint ConnectTo)> _seen = [];

        public (EndPoint Endpoint, EndPoint ConnectTo)[] Seen
        {
            get { lock (_seen) return [.. _seen]; }
        }

        public EndPoint? Dialled { get; private set; }

        public override async ValueTask<EndPoint?> GetSocketConnectEndpointAsync(EndPoint endpoint, CancellationToken cancellationToken)
            => inner is null ? endpoint : await inner.GetSocketConnectEndpointAsync(endpoint, cancellationToken);

        public override async ValueTask<EndPoint?> GetSocketConnectEndpointAsync(EndPoint endpoint, EndPoint connectTo, CancellationToken cancellationToken)
            => Dialled = await base.GetSocketConnectEndpointAsync(endpoint, connectTo, cancellationToken);

        public override ValueTask<Stream?> BeforeAuthenticateAsync(EndPoint endpoint, EndPoint connectTo, ConnectionType connectionType, Socket? socket, CancellationToken cancellationToken)
        {
            lock (_seen) _seen.Add((endpoint, connectTo));
            // the logical endpoint routes the in-process server, as it does any tunnel
            return inner is null ? default : inner.BeforeAuthenticateAsync(endpoint, connectionType, socket, cancellationToken);
        }
    }

#pragma warning disable CS0618 // LoggingTunnel is experimental
    private sealed class TestLoggingTunnel(Tunnel tail) : LoggingTunnel(tail: tail)
    {
        protected override Stream Log(Stream stream, EndPoint endpoint, ConnectionType connectionType) => stream;
    }
#pragma warning restore CS0618

    [Fact]
    public async Task ALoggingTunnelForwardsConnectToItsTail()
    {
        var tail = new RecordingTunnel();
        var logging = new TestLoggingTunnel(tail);

        Assert.Same(Successor, await logging.GetSocketConnectEndpointAsync(Logical, Successor, CancellationToken.None));
        Assert.Same(Successor, tail.Dialled);

        using var proxy = new FakeConnectProxy(); // anything that accepts: the logging tunnel wraps a connected socket
        using var socket = await proxy.ConnectAsync();
        using var stream = await logging.BeforeAuthenticateAsync(Logical, Successor, ConnectionType.Interactive, socket, CancellationToken.None);
        Assert.Equal((Logical, Successor), Assert.Single(tail.Seen));
    }

    [Fact]
    public async Task AMovingThatNamesASuccessorIsPassedToTheTunnel()
    {
        using var server = new InProcessTestServer(log);
        var tunnel = new RecordingTunnel(server.Tunnel);
        var config = server.GetClientConfig(defaultOnly: true);
        config.Protocol = RedisProtocol.Resp3; // MOVING is a RESP3 push
        config.MaintenanceNotifications = MaintenanceNotificationMode.Enabled;
        config.Tunnel = tunnel;

        await using var conn = await ConnectionMultiplexer.ConnectAsync(config);
        await conn.GetDatabase().PingAsync();

        // before any MOVING, the tunnel is told to go where the endpoint is
        var logical = server.DefaultEndPoint;
        Assert.All(tunnel.Seen, s => Assert.Equal(logical, s.ConnectTo));
        var before = tunnel.Seen.Length;

        var successor = new IPEndPoint(IPAddress.Parse("127.0.0.9"), 6380);
        server.SendMoving(null, timeSeconds: 5, newEndpoint: successor, sequenceId: 0);

        // the handoff recycles the connection; the replacement's tunnel call names the successor, and the logical
        // endpoint is unchanged (identity, TLS host and routing stay with it)
        Assert.True(
            await Poll.UntilAsync(() => tunnel.Seen.Skip(before).Any(s => successor.Equals(s.ConnectTo)), timeoutMilliseconds: 15_000),
            "the reconnect should have told the tunnel about the named successor");
        var handoff = tunnel.Seen.Skip(before).First(s => successor.Equals(s.ConnectTo));
        Assert.Equal(logical, handoff.Endpoint);
        log.WriteLine($"tunnel saw: {string.Join(", ", tunnel.Seen.Select(s => $"{Format.ToString(s.Endpoint)} -> {Format.ToString(s.ConnectTo)}"))}");
    }

    /// <summary>Accepts connections, records each HTTP CONNECT request line, and answers 200.</summary>
    private sealed class FakeConnectProxy : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly SemaphoreSlim _lines = new(0);
        private readonly Queue<string> _queue = new();

        public FakeConnectProxy()
        {
            _listener.Start();
            _ = Task.Run(AcceptLoopAsync);
        }

        public IPEndPoint EndPoint => (IPEndPoint)_listener.LocalEndpoint;

        public async Task<Socket> ConnectAsync()
        {
            var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            await socket.ConnectAsync(EndPoint);
            return socket;
        }

        public async Task<string> NextRequestLineAsync()
        {
            Assert.True(await _lines.WaitAsync(10_000), "the proxy saw no request");
            lock (_queue) return _queue.Dequeue();
        }

        private async Task AcceptLoopAsync()
        {
            while (true)
            {
                TcpClient client;
                try
                {
                    client = await _listener.AcceptTcpClientAsync();
                }
                catch
                {
                    return; // stopped
                }
                _ = Task.Run(async () =>
                {
                    using (client)
                    {
                        var stream = client.GetStream();
                        var buffer = new byte[1024];
                        var text = new StringBuilder();
                        while (!text.ToString().Contains("\r\n\r\n"))
                        {
                            var read = await stream.ReadAsync(buffer, 0, buffer.Length);
                            if (read <= 0) return;
                            text.Append(Encoding.ASCII.GetString(buffer, 0, read));
                        }
                        lock (_queue) _queue.Enqueue(text.ToString().Split(["\r\n"], StringSplitOptions.None)[0]);
                        _lines.Release();
                        var ok = Encoding.ASCII.GetBytes("HTTP/1.1 200 OK\r\n\r\n");
                        await stream.WriteAsync(ok, 0, ok.Length);
                        await Task.Delay(500); // let the client read the answer before we close
                    }
                });
            }
        }

        public void Dispose() => _listener.Stop();
    }
}
