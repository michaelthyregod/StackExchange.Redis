using System;
using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace StackExchange.Redis.Configuration
{
    /// <summary>
    /// Allows interception of the transport used to communicate with Redis.
    /// </summary>
    public abstract class Tunnel
    {
        /// <summary>
        /// Gets the underlying socket endpoint to use when connecting to a logical endpoint.
        /// </summary>
        /// <remarks><c>null</c> should be returned if a socket is not required for this endpoint.</remarks>
        public virtual ValueTask<EndPoint?> GetSocketConnectEndpointAsync(EndPoint endpoint, CancellationToken cancellationToken) => new(endpoint);

        /// <summary>
        /// Gets the underlying socket endpoint to use when connecting to a logical endpoint, knowing the address the
        /// library would dial without a tunnel. This is the overload the library calls.
        /// </summary>
        /// <param name="endpoint">The logical endpoint being connected to.</param>
        /// <param name="connectTo">
        /// Where the library would dial without a tunnel: usually <paramref name="endpoint"/> itself, but after a
        /// server maintenance <c>MOVING</c> that names a replacement, that replacement, for as long as the announced
        /// window lasts.
        /// </param>
        /// <param name="cancellationToken">Cancellation for the connect attempt.</param>
        /// <remarks>
        /// <para>
        /// The default asks <see cref="GetSocketConnectEndpointAsync(EndPoint, CancellationToken)"/>, and where that
        /// answers with <paramref name="endpoint"/> itself - "dial the endpoint", as the base implementation does -
        /// dials <paramref name="connectTo"/> instead, which is what the library would have done without a tunnel. Any
        /// other answer (a proxy's address, or <c>null</c> for no socket) is used as given.
        /// </para>
        /// <para>
        /// A tunnel that sends the socket somewhere else, such as a proxy, should tell that hop about
        /// <paramref name="connectTo"/>: see <see cref="BeforeAuthenticateAsync(EndPoint, EndPoint, ConnectionType, Socket?, CancellationToken)"/>.
        /// A tunnel that wraps another should override and forward both new overloads, as
        /// <see cref="LoggingTunnel"/> does; forwarding only the older ones loses <paramref name="connectTo"/>.
        /// </para>
        /// </remarks>
        public virtual ValueTask<EndPoint?> GetSocketConnectEndpointAsync(EndPoint endpoint, EndPoint connectTo, CancellationToken cancellationToken)
        {
            var pending = GetSocketConnectEndpointAsync(endpoint, cancellationToken);
            return pending.IsCompletedSuccessfully
                ? new(Redirect(pending.Result, endpoint, connectTo))
                : Awaited(pending, endpoint, connectTo);

            static EndPoint? Redirect(EndPoint? answer, EndPoint endpoint, EndPoint connectTo)
                => answer is not null && answer.Equals(endpoint) ? connectTo : answer;

            static async ValueTask<EndPoint?> Awaited(ValueTask<EndPoint?> pending, EndPoint endpoint, EndPoint connectTo)
                => Redirect(await pending.ForAwait(), endpoint, connectTo);
        }

        internal virtual bool IsInbuilt => false; // only inbuilt tunnels get added to config strings

        /// <summary>
        /// Allows modification of a <see cref="Socket"/> between creation and connection.
        /// Passed in is the endpoint we're connecting to, which type of connection it is, and the socket itself.
        /// For example, a specific local IP endpoint could be bound, linger time altered, etc.
        /// </summary>
        public virtual ValueTask BeforeSocketConnectAsync(EndPoint endPoint, ConnectionType connectionType, Socket? socket, CancellationToken cancellationToken) => default;

        /// <summary>
        /// Invoked on a connected endpoint before server authentication and other handshakes occur, allowing pre-redis handshakes. By returning a custom <see cref="Stream"/>,
        /// the entire data flow can be intercepted, providing entire custom transports.
        /// </summary>
        public virtual ValueTask<Stream?> BeforeAuthenticateAsync(EndPoint endpoint, ConnectionType connectionType, Socket? socket, CancellationToken cancellationToken) => default;

        /// <summary>
        /// Invoked on a connected endpoint before server authentication and other handshakes occur, knowing the address
        /// the connection is for. This is the overload the library calls.
        /// </summary>
        /// <param name="endpoint">The logical endpoint being connected to.</param>
        /// <param name="connectTo">
        /// The address this connection should reach: usually <paramref name="endpoint"/> itself, but after a server
        /// maintenance <c>MOVING</c> that names a replacement, that replacement. A proxy should ask its next hop for this
        /// address (an HTTP <c>CONNECT</c> to it, for example) rather than for <paramref name="endpoint"/>.
        /// </param>
        /// <param name="connectionType">Whether this is the interactive or subscription connection.</param>
        /// <param name="socket">The connected socket, if one was created.</param>
        /// <param name="cancellationToken">Cancellation for the connect attempt.</param>
        /// <remarks>
        /// The default calls <see cref="BeforeAuthenticateAsync(EndPoint, ConnectionType, Socket?, CancellationToken)"/>,
        /// ignoring <paramref name="connectTo"/>, so existing tunnels behave exactly as before. TLS still verifies against
        /// <paramref name="endpoint"/>, as it does without a tunnel.
        /// </remarks>
        public virtual ValueTask<Stream?> BeforeAuthenticateAsync(EndPoint endpoint, EndPoint connectTo, ConnectionType connectionType, Socket? socket, CancellationToken cancellationToken)
            => BeforeAuthenticateAsync(endpoint, connectionType, socket, cancellationToken);

        /// <summary>
        /// Optionally supply the ENTIRE transport for this connection - the same hijack as
        /// <see cref="BeforeAuthenticateAsync(EndPoint, ConnectionType, Socket?, CancellationToken)"/> one level deeper: instead of yielding a
        /// <see cref="Stream"/> over a socket the library owns, yield a
        /// <see cref="RESPite.Transports.DuplexTransport"/> the tunnel owns, and no socket is created at
        /// all. Return null (the default for every existing tunnel) for the standard socket path.
        /// </summary>
        /// <param name="endpoint">The logical endpoint being connected to.</param>
        /// <param name="connectionType">Whether this is the interactive or subscription connection.</param>
        /// <param name="tls">
        /// The TLS intent this transport must honour: since the transport owns connect and TLS
        /// end-to-end, the library does not (and cannot) apply <see cref="ConfigurationOptions.Ssl"/>
        /// and friends on its behalf.
        /// </param>
        /// <param name="cancellationToken">Cancellation for the connect attempt.</param>
        /// <remarks>
        /// A transport that establishes TLS must report that via
        /// <see cref="RESPite.Transports.DuplexTransport.IsEncrypted"/>; if
        /// <see cref="TlsOptions.IsEnabled"/> is set and the transport reports otherwise, the
        /// connection is failed rather than used.
        /// <para>
        /// The library calls the overload that also takes the address to dial,
        /// <see cref="ConnectTransportAsync(EndPoint, EndPoint, ConnectionType, TlsOptions, CancellationToken)"/>, whose
        /// default implementation calls this one. A tunnel that wraps another should override and forward that
        /// overload, as <see cref="LoggingTunnel"/> does: a wrapper that overrides only this one hides the dial target
        /// from the tunnel it wraps, and forwarding here to a tunnel that implements only the other overload gets
        /// null back, which quietly selects the socket path.
        /// </para>
        /// </remarks>
        [Experimental(RESPite.Experiments.Transport, UrlFormat = RESPite.Experiments.UrlFormat)]
        public virtual ValueTask<RESPite.Transports.DuplexTransport?> ConnectTransportAsync(EndPoint endpoint, ConnectionType connectionType, TlsOptions tls, CancellationToken cancellationToken) => default;

        /// <summary>
        /// <see cref="ConnectTransportAsync(EndPoint, ConnectionType, TlsOptions, CancellationToken)"/>, also told
        /// where to dial. This is the overload the library calls; the default implementation calls the other,
        /// ignoring <paramref name="connectTo"/>.
        /// </summary>
        /// <param name="endpoint">The logical endpoint being connected to; its identity, and the TLS host derived from
        /// it, are unchanged by a handoff.</param>
        /// <param name="connectTo">
        /// Where to dial: <paramref name="endpoint"/> itself, or the replacement a server named during maintenance
        /// (a <c>MOVING</c> notification), for as long as the announced window lasts. The library's own socket path
        /// dials the same target.
        /// </param>
        /// <param name="connectionType">Whether this is the interactive or subscription connection.</param>
        /// <param name="tls">The TLS intent this transport must honour.</param>
        /// <param name="cancellationToken">Cancellation for the connect attempt.</param>
        /// <remarks>
        /// A transport that dials <paramref name="connectTo"/> should verify TLS against the host of
        /// <paramref name="endpoint"/> (<see cref="TlsOptions.ResolveHost(EndPoint)"/>), as the socket path does.
        /// </remarks>
        [Experimental(RESPite.Experiments.Transport, UrlFormat = RESPite.Experiments.UrlFormat)]
        public virtual ValueTask<RESPite.Transports.DuplexTransport?> ConnectTransportAsync(EndPoint endpoint, EndPoint connectTo, ConnectionType connectionType, TlsOptions tls, CancellationToken cancellationToken)
            => ConnectTransportAsync(endpoint, connectionType, tls, cancellationToken);

        private sealed class HttpProxyTunnel : Tunnel
        {
            public EndPoint Proxy { get; }
            public HttpProxyTunnel(EndPoint proxy) => Proxy = proxy ?? throw new ArgumentNullException(nameof(proxy));

            public override ValueTask<EndPoint?> GetSocketConnectEndpointAsync(EndPoint endpoint, CancellationToken cancellationToken) => new(Proxy);

            public override ValueTask<EndPoint?> GetSocketConnectEndpointAsync(EndPoint endpoint, EndPoint connectTo, CancellationToken cancellationToken) => new(Proxy);

            public override ValueTask<Stream?> BeforeAuthenticateAsync(EndPoint endpoint, ConnectionType connectionType, Socket? socket, CancellationToken cancellationToken)
                => BeforeAuthenticateAsync(endpoint, endpoint, connectionType, socket, cancellationToken);

            // the proxy is asked for connectTo: after a MOVING that names a replacement, that is where this connection goes
            public override async ValueTask<Stream?> BeforeAuthenticateAsync(EndPoint endpoint, EndPoint connectTo, ConnectionType connectionType, Socket? socket, CancellationToken cancellationToken)
            {
                if (socket is not null)
                {
                    var encoding = Encoding.ASCII;
                    var ep = Format.ToString(connectTo);
                    const string Prefix = "CONNECT ", Suffix = " HTTP/1.1\r\n\r\n", ExpectedResponse1 = "HTTP/1.1 200 OK\r\n\r\n", ExpectedResponse2 = "HTTP/1.1 200 Connection established\r\n\r\n";
                    byte[] chunk = ArrayPool<byte>.Shared.Rent(Math.Max(
                        encoding.GetByteCount(Prefix) + encoding.GetByteCount(ep) + encoding.GetByteCount(Suffix),
                        Math.Max(encoding.GetByteCount(ExpectedResponse1), encoding.GetByteCount(ExpectedResponse2))));
                    var offset = 0;
                    offset += encoding.GetBytes(Prefix, 0, Prefix.Length, chunk, offset);
                    offset += encoding.GetBytes(ep, 0, ep.Length, chunk, offset);
                    offset += encoding.GetBytes(Suffix, 0, Suffix.Length, chunk, offset);

                    await socket.SendAsync(chunk.AsMemory(0, offset), SocketFlags.None, cancellationToken).ForAwait();

                    // we expect to see: "HTTP/1.1 200 OK\n"; note our buffer is definitely big enough already
                    int toRead = Math.Max(encoding.GetByteCount(ExpectedResponse1), encoding.GetByteCount(ExpectedResponse2)), read;
                    offset = 0;

                    var actualResponse = "";
                    while (toRead > 0 && !actualResponse.EndsWith("\r\n\r\n"))
                    {
                        read = await socket.ReceiveAsync(chunk.AsMemory(offset, toRead), SocketFlags.None, cancellationToken).ForAwait();
                        if (read <= 0) break; // EOF (since we're never doing zero-length reads)
                        toRead -= read;
                        offset += read;

                        actualResponse = encoding.GetString(chunk, 0, offset);
                    }
                    if (toRead != 0 && !actualResponse.EndsWith("\r\n\r\n")) throw new EndOfStreamException("EOF negotiating HTTP tunnel");
                    // lazy
                    if (ExpectedResponse1 != actualResponse && ExpectedResponse2 != actualResponse)
                    {
                        throw new InvalidOperationException("Unexpected response negotiating HTTP tunnel");
                    }
                    ArrayPool<byte>.Shared.Return(chunk);
                }
                return default; // no need for custom stream wrapper here
            }

            internal override bool IsInbuilt => true;
            public override string ToString() => "http:" + Format.ToString(Proxy);
        }

        /// <summary>
        /// Create a tunnel via an HTTP proxy server.
        /// </summary>
        /// <param name="proxy">The endpoint to use as an HTTP proxy server.</param>
        public static Tunnel HttpProxy(EndPoint proxy) => new HttpProxyTunnel(proxy);
    }
}
