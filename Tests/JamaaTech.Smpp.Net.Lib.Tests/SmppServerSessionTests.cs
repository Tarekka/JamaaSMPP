using System;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using JamaaTech.Smpp.Net.Lib.Protocol;
using Xunit;

namespace JamaaTech.Smpp.Net.Lib.Tests
{
    public class SmppServerSessionTests
    {
        [Fact]
        public async Task BindAccepted_CommitsBeforeResponseAndRaisesBoundWithMetadata()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                var bound = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                session.Bound += (sender, args) =>
                {
                    Assert.Equal(SmppSessionState.Transmitter, session.State);
                    bound.TrySetResult(true);
                };
                session.PduReceived += (sender, args) => Assert.Equal(SmppSessionState.Open, session.State);
                session.Start();
                try
                {
                    BindResponse response = await RawSmppTestHelper.BindAsync(
                        pair.Peer, session, SmppSessionState.Transmitter);

                    Assert.Equal(SmppErrorCode.ESME_ROK, response.Header.ErrorCode);
                    await bound.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(SmppSessionState.Transmitter, session.State);
                    Assert.Equal("esme1", session.SystemID);
                    Assert.Equal("test", session.SystemType);
                    Assert.True(session.IsAlive);
                    Assert.NotNull(session.RemoteEndPoint);
                    Assert.NotNull(session.LocalEndPoint);
                }
                finally { session.EndSession(); }
            }
        }

        [Fact]
        public async Task BindRejected_RepliesThenClosesWithBindFailed()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                var closed = new TaskCompletionSource<SmppSessionCloseReason>(TaskCreationOptions.RunContinuationsAsynchronously);
                int boundCount = 0;
                session.PduReceived += (sender, args) => args.Response.Header.ErrorCode = SmppErrorCode.ESME_RINVPASWD;
                session.Bound += (sender, args) => Interlocked.Increment(ref boundCount);
                session.SessionClosed += (sender, args) => closed.TrySetResult(args.Reason);
                session.Start();
                try
                {
                    BindResponse response = await RawSmppTestHelper.BindAsync(
                        pair.Peer, session, SmppSessionState.Transmitter);

                    Assert.Equal(SmppErrorCode.ESME_RINVPASWD, response.Header.ErrorCode);
                    Assert.Equal(SmppSessionCloseReason.BindFailed,
                        await closed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.Equal(0, boundCount);
                    Assert.False(session.IsAlive);
                    Assert.Equal(SmppSessionState.Closed, session.State);
                }
                finally { session.EndSession(); }
            }
        }

        [Fact]
        public async Task DoubleBind_RepliesAlreadyBoundAndSessionStaysOpen()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                var closed = new TaskCompletionSource<SmppSessionCloseReason>(TaskCreationOptions.RunContinuationsAsynchronously);
                session.SessionClosed += (sender, args) => closed.TrySetResult(args.Reason);
                session.Start();
                try
                {
                    Assert.Equal(SmppErrorCode.ESME_ROK,
                        (await RawSmppTestHelper.BindAsync(pair.Peer, session, SmppSessionState.Transmitter)).Header.ErrorCode);

                    var secondBind = new BindTransmitter(session.SmppEncodingService);
                    await RawSmppTestHelper.SendPduAsync(pair.Peer, secondBind);
                    ResponsePDU rejection = Assert.IsAssignableFrom<ResponsePDU>(await RawSmppTestHelper.ReceivePduAsync(pair.Peer));

                    Assert.Equal(CommandType.BindTransmitterResp, rejection.Header.CommandType);
                    Assert.Equal(secondBind.Header.SequenceNumber, rejection.Header.SequenceNumber);
                    Assert.Equal(SmppErrorCode.ESME_RALYBND, rejection.Header.ErrorCode);
                    Assert.True(session.IsAlive);
                    Assert.Equal(SmppSessionState.Transmitter, session.State);

                    await RawSmppTestHelper.SendPduAsync(pair.Peer, new Unbind(session.SmppEncodingService));
                    Assert.Equal(SmppErrorCode.ESME_ROK,
                        (await RawSmppTestHelper.ReceivePduAsync(pair.Peer)).Header.ErrorCode);
                    Assert.Equal(SmppSessionCloseReason.UnbindRequested,
                        await closed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
                }
                finally { session.EndSession(); }
            }
        }

        [Fact]
        public async Task QueuedSubmit_CannotObserveHalfCommittedBind()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                var bindEntered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var releaseBind = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var submitState = new TaskCompletionSource<SmppSessionState>(TaskCreationOptions.RunContinuationsAsynchronously);
                session.PduReceived += (sender, args) =>
                {
                    if (args.Request is BindRequest)
                    {
                        bindEntered.TrySetResult(true);
                        releaseBind.Task.GetAwaiter().GetResult();
                    }
                    else
                    {
                        submitState.TrySetResult(session.State);
                        ((SubmitSmResp)args.Response).MessageID = "queued-42";
                    }
                };
                session.Start();
                try
                {
                    var bind = new BindTransmitter(session.SmppEncodingService);
                    await RawSmppTestHelper.SendPduAsync(pair.Peer, bind);
                    await bindEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));

                    var submit = new SubmitSm(session.SmppEncodingService);
                    await RawSmppTestHelper.SendPduAsync(pair.Peer, submit);
                    releaseBind.TrySetResult(true);

                    ResponsePDU bindResponse = Assert.IsAssignableFrom<ResponsePDU>(await RawSmppTestHelper.ReceivePduAsync(pair.Peer));
                    SubmitSmResp submitResponse = Assert.IsType<SubmitSmResp>(
                        await RawSmppTestHelper.ReceivePduAsync(pair.Peer));

                    Assert.Equal(bind.Header.SequenceNumber, bindResponse.Header.SequenceNumber);
                    Assert.Equal(SmppErrorCode.ESME_ROK, bindResponse.Header.ErrorCode);
                    Assert.Equal(submit.Header.SequenceNumber, submitResponse.Header.SequenceNumber);
                    Assert.Equal("queued-42", submitResponse.MessageID);
                    Assert.Equal(SmppSessionState.Transmitter, await submitState.Task.WaitAsync(TimeSpan.FromSeconds(5)));
                }
                finally
                {
                    releaseBind.TrySetResult(true);
                    session.EndSession();
                }
            }
        }

        [Fact]
        public async Task ReceiverOnlySession_RejectsSubmitWithoutRaisingRequest()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                session.Start();
                try
                {
                    Assert.Equal(SmppErrorCode.ESME_ROK,
                        (await RawSmppTestHelper.BindAsync(pair.Peer, session, SmppSessionState.Receiver)).Header.ErrorCode);
                    int requestCount = 0;
                    session.PduReceived += (sender, args) => Interlocked.Increment(ref requestCount);
                    var submit = new SubmitSm(session.SmppEncodingService);
                    await RawSmppTestHelper.SendPduAsync(pair.Peer, submit);
                    ResponsePDU response = Assert.IsAssignableFrom<ResponsePDU>(await RawSmppTestHelper.ReceivePduAsync(pair.Peer));

                    Assert.Equal(CommandType.SubmitSmResp, response.Header.CommandType);
                    Assert.Equal(SmppErrorCode.ESME_RINVBNDSTS, response.Header.ErrorCode);
                    Assert.Equal(0, requestCount);
                    Assert.True(session.IsAlive);
                }
                finally { session.EndSession(); }
            }
        }

        [Fact]
        public async Task OpenEnquireAndUnbind_RepliesInvalidBindStateAndUnbindCloses()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                var closed = new TaskCompletionSource<SmppSessionCloseReason>(TaskCreationOptions.RunContinuationsAsynchronously);
                session.SessionClosed += (sender, args) => closed.TrySetResult(args.Reason);
                session.Start();
                try
                {
                    await RawSmppTestHelper.SendPduAsync(pair.Peer, new EnquireLink(session.SmppEncodingService));
                    Assert.Equal(SmppErrorCode.ESME_RINVBNDSTS,
                        (await RawSmppTestHelper.ReceivePduAsync(pair.Peer)).Header.ErrorCode);
                    Assert.True(session.IsAlive);

                    await RawSmppTestHelper.SendPduAsync(pair.Peer, new Unbind(session.SmppEncodingService));
                    Assert.Equal(SmppErrorCode.ESME_RINVBNDSTS,
                        (await RawSmppTestHelper.ReceivePduAsync(pair.Peer)).Header.ErrorCode);
                    Assert.Equal(SmppSessionCloseReason.UnbindRequested,
                        await closed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
                }
                finally { session.EndSession(); }
            }
        }

        [Fact]
        public async Task GracefulPeerEOF_ClosesOnceWithTcpClosedReason()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                int closeCount = 0;
                var closed = new TaskCompletionSource<SmppSessionCloseReason>(TaskCreationOptions.RunContinuationsAsynchronously);
                session.SessionClosed += (sender, args) =>
                {
                    Interlocked.Increment(ref closeCount);
                    closed.TrySetResult(args.Reason);
                };
                session.Start();
                try
                {
                    pair.Peer.Shutdown(SocketShutdown.Send);

                    Assert.Equal(SmppSessionCloseReason.TcpIpSessionClosed,
                        await closed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.Equal(1, closeCount);
                    Assert.False(session.IsAlive);
                    Assert.Equal(SmppSessionState.Closed, session.State);
                }
                finally { session.EndSession(); }
            }
        }

        [Theory]
        [InlineData("type")]
        [InlineData("sequence")]
        [InlineData("null")]
        public async Task InvalidReplacementResponse_UsesSystemErrorDefault(string invalidKind)
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                session.Start();
                try
                {
                    await RawSmppTestHelper.BindAsync(pair.Peer, session, SmppSessionState.Transmitter);
                    session.PduReceived += (sender, args) =>
                    {
                        if (invalidKind == "null") { args.Response = null; }
                        else if (invalidKind == "sequence")
                        {
                            args.Response = new SubmitSmResp(
                                new PDUHeader(CommandType.SubmitSmResp, args.Request.Header.SequenceNumber + 1),
                                session.SmppEncodingService);
                        }
                        else
                        {
                            args.Response = new BindTransmitterResp(
                                new PDUHeader(CommandType.BindTransmitterResp, args.Request.Header.SequenceNumber),
                                session.SmppEncodingService);
                        }
                    };
                    var submit = new SubmitSm(session.SmppEncodingService);
                    await RawSmppTestHelper.SendPduAsync(pair.Peer, submit);
                    SubmitSmResp response = Assert.IsType<SubmitSmResp>(
                        await RawSmppTestHelper.ReceivePduAsync(pair.Peer));

                    Assert.Equal(submit.Header.SequenceNumber, response.Header.SequenceNumber);
                    Assert.Equal(SmppErrorCode.ESME_RSYSERR, response.Header.ErrorCode);
                    Assert.True(session.IsAlive);
                }
                finally { session.EndSession(); }
            }
        }

        [Fact]
        public async Task SubmitHandlerException_RepliesSystemErrorAndRemainsBound()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                var handlerException = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
                session.Start();
                try
                {
                    await RawSmppTestHelper.BindAsync(pair.Peer, session, SmppSessionState.Transmitter);
                    session.PduReceived += (sender, args) => throw new InvalidOperationException("submit failed");
                    session.HandlerException += (sender, args) => handlerException.TrySetResult(args.Exception);
                    var submit = new SubmitSm(session.SmppEncodingService);
                    await RawSmppTestHelper.SendPduAsync(pair.Peer, submit);
                    ResponsePDU response = Assert.IsAssignableFrom<ResponsePDU>(await RawSmppTestHelper.ReceivePduAsync(pair.Peer));

                    Assert.Equal(SmppErrorCode.ESME_RSYSERR, response.Header.ErrorCode);
                    Assert.Equal("submit failed", (await handlerException.Task.WaitAsync(TimeSpan.FromSeconds(5))).Message);
                    Assert.True(session.IsAlive);
                    Assert.Equal(SmppSessionState.Transmitter, session.State);
                }
                finally { session.EndSession(); }
            }
        }

        [Fact]
        public async Task BindHandlerException_RepliesSystemErrorThenCloses()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                var closed = new TaskCompletionSource<SmppSessionCloseReason>(TaskCreationOptions.RunContinuationsAsynchronously);
                session.PduReceived += (sender, args) => throw new InvalidOperationException("bind failed");
                session.SessionClosed += (sender, args) => closed.TrySetResult(args.Reason);
                session.Start();
                try
                {
                    BindResponse response = await RawSmppTestHelper.BindAsync(
                        pair.Peer, session, SmppSessionState.Transmitter);

                    Assert.Equal(SmppErrorCode.ESME_RSYSERR, response.Header.ErrorCode);
                    Assert.Equal(SmppSessionCloseReason.BindFailed,
                        await closed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
                }
                finally { session.EndSession(); }
            }
        }

        [Theory]
        [InlineData(true)]
        [InlineData(false)]
        public async Task OutbindIncludingMalformedBody_GetsGenericNackWithoutRequestEvent(bool malformed)
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                int requestCount = 0;
                session.PduReceived += (sender, args) => Interlocked.Increment(ref requestCount);
                session.Start();
                try
                {
                    byte[] body = malformed ? new byte[] { 0 } : new byte[] { 0, 0 };
                    byte[] bytes = new byte[16 + body.Length];
                    WriteUInt32BigEndian(bytes, 0, (uint)bytes.Length);
                    WriteUInt32BigEndian(bytes, 4, (uint)CommandType.OutBind);
                    WriteUInt32BigEndian(bytes, 12, 77);
                    body.CopyTo(bytes, 16);
                    await pair.Peer.SendAsync(bytes, SocketFlags.None);

                    GenericNack nack = Assert.IsType<GenericNack>(await RawSmppTestHelper.ReceivePduAsync(pair.Peer));
                    Assert.Equal(CommandType.GenericNack, nack.Header.CommandType);
                    Assert.Equal(77u, nack.Header.SequenceNumber);
                    Assert.Equal(SmppErrorCode.ESME_RINVCMDID, nack.Header.ErrorCode);
                    Assert.Equal(0, requestCount);
                }
                finally { session.EndSession(); }
            }
        }

        [Fact]
        public async Task SendPduDeliverSm_CorrelatesMatchingResponse()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                session.Start();
                try
                {
                    await RawSmppTestHelper.BindAsync(pair.Peer, session, SmppSessionState.Receiver);
                    byte[] message = new byte[] { 9, 8, 7 };
                    var deliver = new DeliverSm(session.SmppEncodingService);
                    deliver.SourceAddress.Address = "1234";
                    deliver.DestinationAddress.Address = "esme1";
                    deliver.SetMessageBytes(message);

                    Task<ResponsePDU> send = Task.Run(() => session.SendPdu(deliver, 5000));
                    DeliverSm received = Assert.IsType<DeliverSm>(await RawSmppTestHelper.ReceivePduAsync(pair.Peer));
                    Assert.Equal(message, received.GetMessageBytes());
                    ResponsePDU expectedResponse = received.CreateDefaultResponce();
                    await RawSmppTestHelper.SendPduAsync(pair.Peer, expectedResponse);
                    ResponsePDU actualResponse = await send.WaitAsync(TimeSpan.FromSeconds(5));

                    Assert.Equal(deliver.Header.SequenceNumber, actualResponse.Header.SequenceNumber);
                    Assert.Equal(CommandType.DeliverSmResp, actualResponse.Header.CommandType);
                }
                finally { session.EndSession(); }
            }
        }

        [Fact]
        public async Task InvalidLength_SendsGenericNackThenClosesSocket()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                var closed = new TaskCompletionSource<SmppSessionCloseReason>(TaskCreationOptions.RunContinuationsAsynchronously);
                session.SessionClosed += (sender, args) => closed.TrySetResult(args.Reason);
                session.Start();
                try
                {
                    byte[] header = new byte[16];
                    WriteUInt32BigEndian(header, 0, uint.MaxValue);
                    WriteUInt32BigEndian(header, 4, (uint)CommandType.SubmitSm);
                    WriteUInt32BigEndian(header, 12, 99);
                    await pair.Peer.SendAsync(header, SocketFlags.None);

                    GenericNack nack = Assert.IsType<GenericNack>(await RawSmppTestHelper.ReceivePduAsync(pair.Peer));
                    Assert.Equal(SmppErrorCode.ESME_RINVCMDLEN, nack.Header.ErrorCode);
                    Assert.Equal(99u, nack.Header.SequenceNumber);
                    Assert.Equal(SmppSessionCloseReason.TcpIpSessionError,
                        await closed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.All(await RawSmppTestHelper.ReceiveHeaderOrEofAsync(pair.Peer), value => Assert.Equal(0, value));
                }
                finally { session.EndSession(); }
            }
        }

        [Fact]
        public async Task Close_UsesOneSecondDeadlineWhenPeerIgnoresUnbind()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                var closed = new TaskCompletionSource<SmppSessionCloseReason>(TaskCreationOptions.RunContinuationsAsynchronously);
                session.SessionClosed += (sender, args) => closed.TrySetResult(args.Reason);
                session.Start();
                try
                {
                    await RawSmppTestHelper.BindAsync(pair.Peer, session, SmppSessionState.Receiver);
                    var stopwatch = System.Diagnostics.Stopwatch.StartNew();

                    await Task.Run(() => session.Close()).WaitAsync(TimeSpan.FromSeconds(3));
                    stopwatch.Stop();

                    Assert.True(stopwatch.ElapsedMilliseconds < 2500, $"Close took {stopwatch.ElapsedMilliseconds} ms");
                    Assert.Equal(SmppSessionCloseReason.EndSessionCalled,
                        await closed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
                    Assert.False(session.IsAlive);
                    Assert.Equal(SmppSessionState.Closed, session.State);
                }
                finally { session.EndSession(); }
            }
        }

        [Fact]
        public async Task BoundEnquireLink_RepliesOkWithoutRequestEvent()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync(createTcpSession: false))
            {
                SmppServerSession session = RawSmppTestHelper.CreateSession(pair);
                int requestCount = 0;
                session.PduReceived += (sender, args) => Interlocked.Increment(ref requestCount);
                session.Start();
                try
                {
                    await RawSmppTestHelper.BindAsync(pair.Peer, session, SmppSessionState.Transmitter);
                    requestCount = 0;
                    await RawSmppTestHelper.SendPduAsync(pair.Peer, new EnquireLink(session.SmppEncodingService));
                    ResponsePDU response = Assert.IsAssignableFrom<ResponsePDU>(
                        await RawSmppTestHelper.ReceivePduAsync(pair.Peer));

                    Assert.Equal(CommandType.EnquireLinkResp, response.Header.CommandType);
                    Assert.Equal(SmppErrorCode.ESME_ROK, response.Header.ErrorCode);
                    Assert.Equal(0, requestCount);
                }
                finally { session.EndSession(); }
            }
        }

        private static void WriteUInt32BigEndian(byte[] buffer, int offset, uint value)
        {
            buffer[offset] = (byte)(value >> 24);
            buffer[offset + 1] = (byte)(value >> 16);
            buffer[offset + 2] = (byte)(value >> 8);
            buffer[offset + 3] = (byte)value;
        }
    }
}
