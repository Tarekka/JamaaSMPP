using System;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using JamaaTech.Smpp.Net.Client;
using JamaaTech.Smpp.Net.Lib;
using JamaaTech.Smpp.Net.Lib.Protocol;
using JamaaTech.Smpp.Net.Server;
using Xunit;

namespace JamaaTech.Smpp.Net.Lib.Tests
{
    public class SmppServerEndToEndTests
    {
        [Fact]
        public async Task RealClient_ReportsConnectedBindAndBoundWithCorrectSession()
        {
            using (var server = new SmppServer())
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                server.Properties.SystemID = "MySMSC";
                var connected = NewSessionEvent();
                var bindRequest = new TaskCompletionSource<BindRequest>(TaskCreationOptions.RunContinuationsAsynchronously);
                var bound = NewSessionEvent();
                server.ClientConnected += (sender, args) => connected.TrySetResult(args.Session);
                server.BindRequestReceived += (sender, args) =>
                {
                    args.Response.Header.ErrorCode = SmppErrorCode.ESME_ROK;
                    bindRequest.TrySetResult(args.Request);
                };
                server.ClientBound += (sender, args) => bound.TrySetResult(args.Session);
                server.Start();
                using (var client = CreateClient(server))
                {
                    client.ForceConnect(5000);

                    SmppServerSession connectedSession = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    BindRequest request = await bindRequest.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    SmppServerSession boundSession = await bound.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    Assert.Same(connectedSession, boundSession);
                    Assert.Equal("esme1", request.SystemID);
                    Assert.Equal(SmppSessionState.Transceiver, boundSession.State);
                    Assert.Equal("MySMSC", client.Properties.SmscID);
                    Assert.Single(server.Sessions);
                }
            }
        }

        [Fact]
        public async Task RealClient_SendMessageReceivesServerMessageId()
        {
            using (var server = new SmppServer())
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                server.BindRequestReceived += (sender, args) => { };
                server.RequestReceived += (sender, args) =>
                {
                    if (args.Request is SubmitSm) { ((SubmitSmResp)args.Response).MessageID = "id-42"; }
                };
                server.Start();
                using (var client = CreateClient(server))
                {
                    client.ForceConnect(5000);
                    string messageId = client.SendMessage(new TextMessage
                    {
                        Text = "hello",
                        DestinationAddress = "1234",
                        SourceAddress = "esme1"
                    }, DataCoding.ASCII);

                    Assert.Equal("id-42", messageId);
                }
            }
        }

        [Fact]
        public async Task RealClient_ReceivesDeliveryReceiptAndServerCorrelatesResponse()
        {
            SmppServerSession boundSession = null;
            using (var server = new SmppServer())
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                var bound = NewSessionEvent();
                server.BindRequestReceived += (sender, args) => { };
                server.ClientBound += (sender, args) => bound.TrySetResult(args.Session);
                server.Start();
                using (var client = CreateClient(server))
                {
                    var delivered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                    client.MessageDelivered += (sender, args) => delivered.TrySetResult(true);
                    client.ForceConnect(5000);
                    boundSession = await bound.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    var deliver = new DeliverSm(server.Properties.SmppEncodingService)
                    {
                        EsmClass = EsmClass.DeliveryReceipt
                    };
                    deliver.SourceAddress.Ton = TypeOfNumber.Alphanumeric;
                    deliver.SourceAddress.Address = "1234";
                    deliver.DestinationAddress.Address = "esme1";
                    deliver.SetMessageBytes(System.Text.Encoding.ASCII.GetBytes(
                        "id:42 submit date:2601010000 done date:2601010001 stat:DELIVRD err:000"));

                    Task<ResponsePDU> send = Task.Run(() => boundSession.SendPdu(deliver, 5000));
                    await delivered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    ResponsePDU response = await send.WaitAsync(TimeSpan.FromSeconds(5));

                    Assert.Equal(CommandType.DeliverSmResp, response.Header.CommandType);
                    Assert.Equal(SmppErrorCode.ESME_ROK, response.Header.ErrorCode);
                }
            }
        }

        [Fact]
        public async Task Shutdown_IsBoundedWhenRawPeerIgnoresUnbind()
        {
            using (var server = new SmppServer())
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                var bound = NewSessionEvent();
                var disconnected = new TaskCompletionSource<SmppSessionCloseReason>(TaskCreationOptions.RunContinuationsAsynchronously);
                server.BindRequestReceived += (sender, args) => { };
                server.ClientBound += (sender, args) => bound.TrySetResult(args.Session);
                server.ClientDisconnected += (sender, args) => disconnected.TrySetResult(args.Reason);
                server.Start();
                using (var peer = new TcpClient())
                {
                    await peer.ConnectAsync(IPAddress.Loopback, server.Properties.BoundPort);
                    BindResponse bindResponse = await BindRawAsync(peer.Client, SmppSessionState.Receiver);
                    Assert.Equal(SmppErrorCode.ESME_ROK, bindResponse.Header.ErrorCode);
                    await bound.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    var stopwatch = System.Diagnostics.Stopwatch.StartNew();

                    await Task.Run(() => server.Shutdown()).WaitAsync(TimeSpan.FromSeconds(4));
                    stopwatch.Stop();

                    Assert.True(stopwatch.ElapsedMilliseconds < 3500, $"Shutdown took {stopwatch.ElapsedMilliseconds} ms");
                    Assert.False(server.Started);
                    Assert.Equal(0, server.Properties.BoundPort);
                    Assert.Empty(server.Sessions);
                    Assert.Equal(SmppSessionCloseReason.ServerShutdown,
                        await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5)));
                }
            }
        }

        [Fact]
        public async Task ServerShutdown_ClosesRealClient()
        {
            SmppServerSession session = null;
            using (var server = new SmppServer())
            using (var client = new SmppClient { AutoReconnectDelay = 10000 })
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                var bound = NewSessionEvent();
                server.BindRequestReceived += (sender, args) => { };
                server.ClientBound += (sender, args) => bound.TrySetResult(args.Session);
                server.Start();
                ConfigureClient(client, server);
                client.ForceConnect(5000);
                session = await bound.Task.WaitAsync(TimeSpan.FromSeconds(5));

                await Task.Run(() => server.Shutdown()).WaitAsync(TimeSpan.FromSeconds(4));

                var stopwatch = System.Diagnostics.Stopwatch.StartNew();
                while (client.ConnectionState != SmppConnectionState.Closed &&
                    stopwatch.Elapsed < TimeSpan.FromSeconds(5))
                {
                    await Task.Delay(10);
                }
                Assert.Equal(SmppConnectionState.Closed, client.ConnectionState);
                Assert.False(session.IsAlive);
            }
        }

        [Fact]
        public async Task RejectedBind_SurfacesSmppBindExceptionOnClient()
        {
            using (var server = new SmppServer())
            using (var client = new SmppClient { AutoReconnectDelay = 10000 })
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                server.BindRequestReceived += (sender, args) =>
                    args.Response.Header.ErrorCode = SmppErrorCode.ESME_RINVPASWD;
                server.Start();
                ConfigureClient(client, server);

                Exception error = Record.Exception(() => client.ForceConnect(5000));

                Assert.Same(error, client.LastException);
                SmppBindException bindException = Assert.IsType<SmppBindException>(client.LastException);
                Assert.Equal(SmppErrorCode.ESME_RINVPASWD, bindException.ErrorCode);
            }
        }

        [Fact]
        public async Task MaxConnections_DropsSecondClient()
        {
            using (var server = new SmppServer())
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                server.Properties.MaxConnections = 1;
                var bound = NewSessionEvent();
                server.BindRequestReceived += (sender, args) => { };
                server.ClientBound += (sender, args) => bound.TrySetResult(args.Session);
                server.Start();
                using (var first = new TcpClient())
                using (var second = new TcpClient())
                {
                    await first.ConnectAsync(IPAddress.Loopback, server.Properties.BoundPort);
                    Assert.Equal(SmppErrorCode.ESME_ROK,
                        (await BindRawAsync(first.Client, SmppSessionState.Transceiver)).Header.ErrorCode);
                    await bound.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    await second.ConnectAsync(IPAddress.Loopback, server.Properties.BoundPort);
                    try
                    {
                        await second.Client.SendAsync(new BindTransmitter(new SmppEncodingService()).GetBytes(), SocketFlags.None);
                    }
                    catch (SocketException ex) when (ex.SocketErrorCode == SocketError.ConnectionReset)
                    {
                        // The over-limit connection may already have been reset.
                    }
                    try
                    {
                        Assert.All(await RawSmppTestHelper.ReceiveHeaderOrEofAsync(second.Client),
                            value => Assert.Equal(0, value));
                    }
                    catch (SocketException ex) when (ex.SocketErrorCode == SocketError.ConnectionReset)
                    {
                        // Some platforms reset an over-limit accepted socket instead of sending FIN.
                    }
                    Assert.Equal(1, server.SessionCount);
                }
            }
        }

        [Fact]
        public async Task BindTimeout_ClosesOnlyUnboundConnection()
        {
            using (var server = new SmppServer())
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                server.Properties.BindTimeout = 500;
                SmppServerSession activeSession = null;
                server.BindRequestReceived += (sender, args) => { };
                server.ClientBound += (sender, args) => activeSession = args.Session;
                server.Start();
                using (var active = new TcpClient())
                {
                    await active.ConnectAsync(IPAddress.Loopback, server.Properties.BoundPort);
                    await BindRawAsync(active.Client, SmppSessionState.Transceiver);
                    var disconnected = new TaskCompletionSource<SmppServerDisconnectedEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);
                    server.ClientDisconnected += (sender, args) => disconnected.TrySetResult(args);
                    using (var unbound = new TcpClient())
                    {
                        await unbound.ConnectAsync(IPAddress.Loopback, server.Properties.BoundPort);

                        SmppServerDisconnectedEventArgs args = await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Equal(SmppSessionCloseReason.BindTimeout, args.Reason);
                        Assert.NotSame(activeSession, args.Session);
                        Assert.True(activeSession.IsAlive);
                    }
                }
            }
        }

        [Fact]
        public async Task IdleTimeout_TracksRequestAndResponseActivity()
        {
            using (var server = new SmppServer())
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                server.Properties.IdleTimeout = 800;
                SmppServerSession session = null;
                var bound = NewSessionEvent();
                server.BindRequestReceived += (sender, args) => { };
                server.ClientBound += (sender, args) =>
                {
                    session = args.Session;
                    bound.TrySetResult(args.Session);
                };
                server.Start();
                using (var peer = new TcpClient())
                {
                    await peer.ConnectAsync(IPAddress.Loopback, server.Properties.BoundPort);
                    Assert.Equal(SmppErrorCode.ESME_ROK,
                        (await BindRawAsync(peer.Client, SmppSessionState.Transceiver)).Header.ErrorCode);
                    session = await bound.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    DateTime beforeRequest = session.LastActivityUtc;
                    await RawSmppTestHelper.SendPduAsync(peer.Client, new EnquireLink(new SmppEncodingService()));
                    Assert.Equal(SmppErrorCode.ESME_ROK,
                        (await RawSmppTestHelper.ReceivePduAsync(peer.Client)).Header.ErrorCode);
                    Assert.True(session.LastActivityUtc >= beforeRequest);
                    DateTime afterRequest = session.LastActivityUtc;
                    var disconnected = NewDisconnectedEvent();
                    server.ClientDisconnected += (sender, args) => disconnected.TrySetResult(args);

                    var enquireLink = new EnquireLink(new SmppEncodingService());
                    Task<ResponsePDU> send = Task.Run(() => session.SendPdu(enquireLink, 5000));
                    RequestPDU received = Assert.IsAssignableFrom<RequestPDU>(
                        await RawSmppTestHelper.ReceivePduAsync(peer.Client));
                    await RawSmppTestHelper.SendPduAsync(peer.Client, received.CreateDefaultResponce());
                    await send.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True(session.LastActivityUtc >= afterRequest);

                    SmppServerDisconnectedEventArgs closed = await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(SmppSessionCloseReason.IdleTimeout, closed.Reason);
                }
            }
        }

        [Fact]
        public async Task NoRequestHandler_UsesDocumentedFailClosedResponses()
        {
            using (var server = new SmppServer())
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                server.BindRequestReceived += (sender, args) => { };
                server.Start();
                using (var peer = new TcpClient())
                {
                    await peer.ConnectAsync(IPAddress.Loopback, server.Properties.BoundPort);
                    Assert.Equal(SmppErrorCode.ESME_ROK,
                        (await BindRawAsync(peer.Client, SmppSessionState.Transceiver)).Header.ErrorCode);
                    var cases = new[]
                    {
                        Tuple.Create(CommandType.SubmitSm, SmppErrorCode.ESME_RSUBMITFAIL),
                        Tuple.Create(CommandType.DataSm, SmppErrorCode.ESME_RSYSERR),
                        Tuple.Create(CommandType.QuerySm, SmppErrorCode.ESME_RQUERYFAIL),
                        Tuple.Create(CommandType.CancelSm, SmppErrorCode.ESME_RCANCELFAIL),
                        Tuple.Create(CommandType.ReplaceSm, SmppErrorCode.ESME_RREPLACEFAIL)
                    };
                    foreach (var testCase in cases)
                    {
                        var request = (RequestPDU)PDU.CreatePDU(
                            new PDUHeader(testCase.Item1, (uint)testCase.Item2), new SmppEncodingService());
                        await RawSmppTestHelper.SendPduAsync(peer.Client, request);
                        ResponsePDU response = Assert.IsAssignableFrom<ResponsePDU>(
                            await RawSmppTestHelper.ReceivePduAsync(peer.Client));
                        Assert.Equal(testCase.Item2, response.Header.ErrorCode);
                    }
                }
            }
        }

        [Fact]
        public async Task NoBindHandler_FailsClosed()
        {
            using (var server = new SmppServer())
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                server.RequestReceived += (sender, args) => { };
                server.Start();
                using (var peer = new TcpClient())
                {
                    await peer.ConnectAsync(IPAddress.Loopback, server.Properties.BoundPort);
                    BindResponse response = await BindRawAsync(peer.Client, SmppSessionState.Transceiver);

                    Assert.Equal(SmppErrorCode.ESME_RBINDFAIL, response.Header.ErrorCode);
                    Assert.All(await RawSmppTestHelper.ReceiveHeaderOrEofAsync(peer.Client),
                        value => Assert.Equal(0, value));
                }
            }
        }

        [Fact]
        public async Task ImmediateEOF_PublishesExactlyOneDisconnectAndRestartIgnoresStaleClose()
        {
            using (var server = new SmppServer())
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                var connected = NewSessionEvent();
                int disconnectCount = 0;
                var disconnected = NewDisconnectedEvent();
                server.ClientConnected += (sender, args) => connected.TrySetResult(args.Session);
                server.ClientDisconnected += (sender, args) =>
                {
                    Interlocked.Increment(ref disconnectCount);
                    disconnected.TrySetResult(args);
                };
                server.Start();
                using (var peer = new TcpClient())
                {
                    await peer.ConnectAsync(IPAddress.Loopback, server.Properties.BoundPort);
                    SmppServerSession session = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    peer.Client.Shutdown(SocketShutdown.Send);

                    SmppServerDisconnectedEventArgs args = await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(SmppSessionCloseReason.TcpIpSessionClosed, args.Reason);
                    Assert.Same(session, args.Session);
                    Assert.Equal(1, disconnectCount);

                    server.Restart();
                    session.EndSession();
                    Assert.Equal(1, disconnectCount);
                    Assert.True(server.Started);
                }
            }
        }

        [Fact]
        public async Task QueuedRequestAfterTerminalClose_DoesNotRaiseApplicationEvent()
        {
            using (var server = new SmppServer())
            {
                server.Properties.IPAddress = IPAddress.Loopback;
                server.Properties.Port = 0;
                var bindEntered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseBind = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var connected = NewSessionEvent();
                int requestCount = 0;
                server.ClientConnected += (sender, args) => connected.TrySetResult(args.Session);
                server.BindRequestReceived += (sender, args) =>
                {
                    bindEntered.TrySetResult(true);
                    releaseBind.Task.GetAwaiter().GetResult();
                };
                server.RequestReceived += (sender, args) => Interlocked.Increment(ref requestCount);
                server.Start();
                using (var peer = new TcpClient())
                {
                    await peer.ConnectAsync(IPAddress.Loopback, server.Properties.BoundPort);
                    SmppServerSession session = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    var bind = new BindTransmitter(new SmppEncodingService());
                    await RawSmppTestHelper.SendPduAsync(peer.Client, bind);
                    await bindEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    await RawSmppTestHelper.SendPduAsync(peer.Client, new SubmitSm(new SmppEncodingService()));

                    session.EndSession(SmppSessionCloseReason.ServerShutdown);
                    releaseBind.TrySetResult(true);
                    Assert.Equal(0, requestCount);
                    Assert.False(session.IsAlive);
                }
            }
        }

        [Fact]
        public void PortInUse_ThrowsSmppServerException()
        {
            using (var first = new SmppServer())
            using (var second = new SmppServer())
            {
                first.Properties.IPAddress = IPAddress.Loopback;
                first.Properties.Port = 0;
                first.Start();
                second.Properties.IPAddress = IPAddress.Loopback;
                second.Properties.Port = first.Properties.BoundPort;

                Assert.Throws<SmppServerException>(() => second.Start());
                Assert.IsType<SmppServerException>(second.LastException);
            }
        }

        private static TaskCompletionSource<SmppServerSession> NewSessionEvent()
        {
            return new TaskCompletionSource<SmppServerSession>(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        private static TaskCompletionSource<SmppServerDisconnectedEventArgs> NewDisconnectedEvent()
        {
            return new TaskCompletionSource<SmppServerDisconnectedEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        private static SmppClient CreateClient(SmppServer server)
        {
            var client = new SmppClient { AutoReconnectDelay = 10000 };
            ConfigureClient(client, server);
            return client;
        }

        private static void ConfigureClient(SmppClient client, SmppServer server)
        {
            client.Properties.Host = IPAddress.Loopback.ToString();
            client.Properties.Port = server.Properties.BoundPort;
            client.Properties.SystemID = "esme1";
            client.Properties.Password = "secret";
            client.Properties.SystemType = "";
            client.Properties.UseSeparateConnections = false;
        }

        private static async Task<BindResponse> BindRawAsync(Socket socket, SmppSessionState state)
        {
            BindRequest request;
            if (state == SmppSessionState.Receiver) { request = new BindReceiver(new SmppEncodingService()); }
            else if (state == SmppSessionState.Transceiver) { request = new BindTransceiver(new SmppEncodingService()); }
            else { request = new BindTransmitter(new SmppEncodingService()); }
            request.SystemID = "esme1";
            request.Password = "secret";
            await RawSmppTestHelper.SendPduAsync(socket, request);
            return Assert.IsAssignableFrom<BindResponse>(await RawSmppTestHelper.ReceivePduAsync(socket));
        }
    }
}
