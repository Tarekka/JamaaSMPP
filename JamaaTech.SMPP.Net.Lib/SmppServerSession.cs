using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using JamaaTech.Smpp.Net.Lib.Networking;
using JamaaTech.Smpp.Net.Lib.Protocol;

namespace JamaaTech.Smpp.Net.Lib
{
    public class SmppServerSession
    {
        private static readonly global::Common.Logging.ILog _Log =
            global::Common.Logging.LogManager.GetLogger(System.Reflection.MethodBase.GetCurrentMethod().DeclaringType);

        #region Variables
        private object vControlLock;
        private object vTerminalLock;
        private int vState;
        private int vTerminalState;
        private int vForceClosed;
        private int vIsAlive;
        private bool vStarted;
        private long vSessionId;
        private long vConnectedUtcTicks;
        private long vLastActivityUtcTicks;
        private int vDefaultResponseTimeout;
        private SmppSessionCloseReason vCloseReason;
        private Exception vCloseException;
        private TaskCompletionSource<bool> vCloseCompletion;
        private IPEndPoint vRemoteEndPoint;
        private IPEndPoint vLocalEndPoint;
        private string vSystemId;
        private string vSystemType;
        private TypeOfNumber vAddressTon;
        private NumberingPlanIndicator vAddressNpi;
        private byte vInterfaceVersion;
        private string vAddressRange;
        private SmppEncodingService vSmppEncodingService;
        private TcpIpSession vTcpIpSession;
        private PDUTransmitter vTransmitter;
        private SmppServerResponseHandler vResponseHandler;
        private StreamParser vStreamParser;
        #endregion

        #region Constructors
        private SmppServerSession(
            long sessionId,
            SmppEncodingService smppEncodingService,
            int defaultResponseTimeout)
        {
            vControlLock = new object();
            vTerminalLock = new object();
            vState = (int)SmppSessionState.Open;
            vSessionId = sessionId;
            vSmppEncodingService = smppEncodingService;
            vDefaultResponseTimeout = defaultResponseTimeout;
            vSystemId = "";
            vSystemType = "";
            vAddressRange = "";
            vCloseCompletion = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        }
        #endregion

        #region Events
        public event EventHandler<PduReceivedEventArgs> PduReceived;
        public event EventHandler<EventArgs> Bound;
        public event EventHandler<SmppSessionClosedEventArgs> SessionClosed;
        public event EventHandler<PDUErrorEventArgs> PduError;
        public event EventHandler<SmppSessionExceptionEventArgs> HandlerException;
        #endregion

        #region Properties
        public long SessionId
        {
            get { return vSessionId; }
        }

        public bool IsAlive
        {
            get
            {
                return Volatile.Read(ref vIsAlive) == 1 && Volatile.Read(ref vTerminalState) == 0;
            }
        }

        public SmppSessionState State
        {
            get { return (SmppSessionState)Volatile.Read(ref vState); }
        }

        public IPEndPoint RemoteEndPoint
        {
            get { return vRemoteEndPoint; }
        }

        public IPEndPoint LocalEndPoint
        {
            get { return vLocalEndPoint; }
        }

        public DateTime ConnectedUtc
        {
            get { return new DateTime(vConnectedUtcTicks, DateTimeKind.Utc); }
        }

        public DateTime LastActivityUtc
        {
            get { return new DateTime(Interlocked.Read(ref vLastActivityUtcTicks), DateTimeKind.Utc); }
        }

        public string SystemID
        {
            get { return vSystemId; }
        }

        public string SystemType
        {
            get { return vSystemType; }
        }

        public TypeOfNumber AddressTon
        {
            get { return vAddressTon; }
        }

        public NumberingPlanIndicator AddressNpi
        {
            get { return vAddressNpi; }
        }

        public byte InterfaceVersion
        {
            get { return vInterfaceVersion; }
        }

        public string AddressRange
        {
            get { return vAddressRange; }
        }

        public SmppEncodingService SmppEncodingService
        {
            get { return vSmppEncodingService; }
        }

        public int DefaultResponseTimeout
        {
            get { return Volatile.Read(ref vDefaultResponseTimeout); }
            set { Volatile.Write(ref vDefaultResponseTimeout, value); }
        }

        public TcpIpSessionProperties TcpIpProperties
        {
            get { return vTcpIpSession.Properties; }
        }

        internal Task CloseCompletion
        {
            get { return vCloseCompletion.Task; }
        }

        internal event Action<SmppServerSession, SmppSessionCloseReason, Exception> TerminalClosed;
        #endregion

        #region Methods
        public static SmppServerSession Create(
            Socket socket,
            long sessionId,
            SmppEncodingService smppEncodingService,
            IResponseHandler responseHandler,
            int maxPduLength,
            int defaultResponseTimeout)
        {
            if (smppEncodingService == null) { throw new ArgumentNullException("smppEncodingService"); }
            if (responseHandler == null) { throw new ArgumentNullException("responseHandler"); }
            TcpIpSession tcpIpSession = null;
            SmppServerSession session = null;
            try
            {
                tcpIpSession = TcpIpSession.OpenServerSession(socket);
                session = new SmppServerSession(sessionId, smppEncodingService, defaultResponseTimeout);
                session.vTcpIpSession = tcpIpSession;
                session.vRemoteEndPoint = (IPEndPoint)tcpIpSession.Properties.RemoteEndPoint;
                session.vLocalEndPoint = (IPEndPoint)tcpIpSession.Properties.LocalEndPoint;
                long utcNow = DateTime.UtcNow.Ticks;
                session.vConnectedUtcTicks = utcNow;
                session.vLastActivityUtcTicks = utcNow;
                session.vIsAlive = 1;
                session.AssembleComponents(maxPduLength, responseHandler);
                return session;
            }
            catch (Exception ex)
            {
                if (session != null) { session.EndSession(SmppSessionCloseReason.TcpIpSessionError, ex); }
                else { socket.Dispose(); }
                throw;
            }
        }

        public void Start()
        {
            try
            {
                lock (vControlLock)
                {
                    if (vStarted) { return; }
                    lock (vTerminalLock)
                    {
                        if (vTerminalState != 0) { return; }
                        vStarted = true;
                        vStreamParser.Start();
                    }
                }
            }
            catch (Exception ex)
            {
                lock (vTerminalLock) { vStarted = false; }
                EndSession(SmppSessionCloseReason.TcpIpSessionError, ex);
                throw;
            }
        }

        private void AssembleComponents(int maxPduLength, IResponseHandler responseHandler)
        {
            vTransmitter = new PDUTransmitter(vTcpIpSession);
            vResponseHandler = new SmppServerResponseHandler(responseHandler, this);
            vStreamParser = new StreamParser(
                vTcpIpSession,
                vResponseHandler,
                PduRequestProcessorCallback,
                vSmppEncodingService)
            {
                MaxPduLength = maxPduLength
            };
            vStreamParser.FatalErrorCallback = FatalParserErrorCallback;
            vStreamParser.PDUError += PduErrorEventHandler;
            vStreamParser.ParserException += ParserExceptionEventHandler;
            vTcpIpSession.SessionClosed += TcpIpSessionClosedEventHandler;
        }

        private void PduRequestProcessorCallback(RequestPDU pdu)
        {
            SmppSessionState state;
            lock (vControlLock)
            {
                if (!IsAlive) { return; }
                RecordActivity();
                if (pdu is BindRequest)
                {
                    HandleBindRequest((BindRequest)pdu);
                    return;
                }
                if (pdu is Unbind)
                {
                    HandleUnbindRequest((Unbind)pdu);
                    return;
                }
                state = State;
            }

            try
            {
                if (pdu is Outbind)
                {
                    SendResponse(PDU.GenericNack(pdu.Header, SmppErrorCode.ESME_RINVCMDID, vSmppEncodingService));
                    return;
                }
                if (pdu is EnquireLink)
                {
                    SendResponse(state == SmppSessionState.Open
                        ? CreateErrorResponse(pdu, SmppErrorCode.ESME_RINVBNDSTS)
                        : pdu.CreateDefaultResponce());
                    return;
                }
                if (state == SmppSessionState.Open)
                {
                    SendResponse(CreateErrorResponse(pdu, SmppErrorCode.ESME_RINVBNDSTS));
                    return;
                }
                if ((pdu.AllowedSource & SmppEntityType.ESME) == 0 ||
                    (pdu.AllowedSession & state) == 0)
                {
                    SendResponse(CreateErrorResponse(pdu, SmppErrorCode.ESME_RINVBNDSTS));
                    return;
                }
                if (IsAlive)
                {
                    ResponsePDU defaultResponse = pdu.HasResponse ? pdu.CreateDefaultResponce() : null;
                    bool handlerFailed;
                    ResponsePDU response = RaisePduReceivedEvent(pdu, defaultResponse, out handlerFailed);
                    if (IsAlive && response != null) { SendResponse(response); }
                }
            }
            catch (Exception ex)
            {
                if (IsAlive) { EndSession(SmppSessionCloseReason.TcpIpSessionError, ex); }
                else { throw; }
            }
        }

        private void HandleBindRequest(BindRequest request)
        {
            if (State != SmppSessionState.Open)
            {
                ResponsePDU alreadyBound = request.CreateDefaultResponce();
                alreadyBound.Header.ErrorCode = SmppErrorCode.ESME_RALYBND;
                SendResponse(alreadyBound);
                return;
            }

            ResponsePDU defaultResponse = request.CreateDefaultResponce();
            bool handlerFailed;
            ResponsePDU response = RaisePduReceivedEvent(request, defaultResponse, out handlerFailed);
            try
            {
                if (response == null)
                {
                    response = defaultResponse;
                    response.Header.ErrorCode = SmppErrorCode.ESME_RSYSERR;
                }
                if (response.Header.ErrorCode == SmppErrorCode.ESME_ROK && !TryCommitBindState(request))
                {
                    return;
                }
                SendResponse(response);
                if (response.Header.ErrorCode != SmppErrorCode.ESME_ROK || handlerFailed)
                {
                    EndSession(SmppSessionCloseReason.BindFailed);
                }
                else if (IsAlive)
                {
                    RaiseBoundEvent();
                }
            }
            catch (Exception ex)
            {
                EndSession(SmppSessionCloseReason.BindFailed, ex);
            }
        }

        private bool TryCommitBindState(BindRequest request)
        {
            SmppSessionState boundState;
            switch (request.Header.CommandType)
            {
                case CommandType.BindTransmitter:
                    boundState = SmppSessionState.Transmitter;
                    break;
                case CommandType.BindReceiver:
                    boundState = SmppSessionState.Receiver;
                    break;
                default:
                    boundState = SmppSessionState.Transceiver;
                    break;
            }
            vSystemId = request.SystemID;
            vSystemType = request.SystemType;
            vAddressTon = request.AddressTon;
            vAddressNpi = request.AddressNpi;
            vInterfaceVersion = request.InterfaceVersion;
            vAddressRange = request.AddressRange;
            int previous = Interlocked.CompareExchange(
                ref vState, (int)boundState, (int)SmppSessionState.Open);
            if (previous == (int)SmppSessionState.Open) { return true; }
            EndSession(SmppSessionCloseReason.BindFailed);
            return false;
        }

        private void HandleUnbindRequest(Unbind request)
        {
            ResponsePDU response = request.CreateDefaultResponce();
            if (State == SmppSessionState.Open)
            {
                response.Header.ErrorCode = SmppErrorCode.ESME_RINVBNDSTS;
            }
            try
            {
                SendResponse(response);
            }
            finally
            {
                EndSession(SmppSessionCloseReason.UnbindRequested);
            }
        }

        private ResponsePDU RaisePduReceivedEvent(
            RequestPDU request,
            ResponsePDU defaultResponse,
            out bool handlerFailed)
        {
            handlerFailed = false;
            PduReceivedEventArgs eventArgs = new PduReceivedEventArgs(request)
            {
                Response = defaultResponse
            };
            try
            {
                if (PduReceived != null) { PduReceived(this, eventArgs); }
            }
            catch (Exception ex)
            {
                handlerFailed = true;
                _Log.Error("Server PduReceived handler failed", ex);
                RaiseHandlerException(ex, request);
                if (defaultResponse != null)
                {
                    defaultResponse.Header.ErrorCode = SmppErrorCode.ESME_RSYSERR;
                    return defaultResponse;
                }
                return null;
            }

            ResponsePDU replacement = eventArgs.Response;
            if (defaultResponse == null) { return replacement; }
            if (Object.ReferenceEquals(replacement, defaultResponse)) { return defaultResponse; }
            if (replacement == null)
            {
                defaultResponse.Header.ErrorCode = SmppErrorCode.ESME_RSYSERR;
                return defaultResponse;
            }
            if (replacement.Header.SequenceNumber != request.Header.SequenceNumber ||
                replacement.Header.CommandType != defaultResponse.Header.CommandType)
            {
                _Log.WarnFormat(
                    "Rejected replacement response with command {0} and sequence {1}; expected command {2} and sequence {3}",
                    replacement.Header.CommandType,
                    replacement.Header.SequenceNumber,
                    defaultResponse.Header.CommandType,
                    defaultResponse.Header.SequenceNumber);
                defaultResponse.Header.ErrorCode = SmppErrorCode.ESME_RSYSERR;
                return defaultResponse;
            }
            return replacement;
        }

        private ResponsePDU CreateErrorResponse(RequestPDU request, SmppErrorCode errorCode)
        {
            ResponsePDU response = request.HasResponse ? request.CreateDefaultResponce() : null;
            if (response == null)
            {
                response = PDU.GenericNack(request.Header, errorCode, vSmppEncodingService);
            }
            else
            {
                response.Header.ErrorCode = errorCode;
            }
            return response;
        }

        public ResponsePDU SendPdu(RequestPDU pdu)
        {
            return SendPdu(pdu, DefaultResponseTimeout);
        }

        /// <summary>
        /// Sends a server-initiated request and waits for its response. Existing
        /// IResponseHandler implementations clamp explicit timeouts below 5000 ms
        /// to their default timeout. Closing uses a separate one-second deadline.
        /// </summary>
        public ResponsePDU SendPdu(RequestPDU pdu, int timeout)
        {
            ValidateOutgoingRequest(pdu);
            bool expectsResponse = pdu.HasResponse;
            if (expectsResponse) { vResponseHandler.Register(pdu); }
            try
            {
                vTransmitter.Send(pdu);
                RecordActivity();
                if (expectsResponse)
                {
                    try { return vResponseHandler.WaitResponse(pdu, timeout); }
                    finally { vResponseHandler.RemovePending(pdu); }
                }
                return pdu.EmptyResponse ? pdu.GenericNack(SmppErrorCode.ESME_ROK) : null;
            }
            catch
            {
                vResponseHandler.RemovePending(pdu);
                throw;
            }
        }

        /// <summary>
        /// Sends asynchronously, then waits synchronously for correlation just like
        /// SmppClientSession. The token can cancel waiting for the TCP send lock,
        /// but not an in-flight socket send or the response wait.
        /// </summary>
        public async Task<ResponsePDU> SendPduAsync(
            RequestPDU pdu,
            int timeout,
            CancellationToken cancellationToken = default)
        {
            ValidateOutgoingRequest(pdu);
            bool expectsResponse = pdu.HasResponse;
            if (expectsResponse) { vResponseHandler.Register(pdu); }
            try
            {
                await vTransmitter.SendAsync(pdu, cancellationToken).ConfigureAwait(false);
                RecordActivity();
                if (expectsResponse)
                {
                    try { return vResponseHandler.WaitResponse(pdu, timeout); }
                    finally { vResponseHandler.RemovePending(pdu); }
                }
                return pdu.EmptyResponse ? pdu.GenericNack(SmppErrorCode.ESME_ROK) : null;
            }
            catch
            {
                vResponseHandler.RemovePending(pdu);
                throw;
            }
        }

        private void ValidateOutgoingRequest(RequestPDU pdu)
        {
            if (pdu == null) { throw new ArgumentNullException("pdu"); }
            lock (vControlLock)
            {
                if (!IsAlive)
                {
                    throw new TcpIpSessionClosedException("The SMPP server session is closing or closed");
                }
                if ((pdu.AllowedSource & SmppEntityType.SMSC) == 0 ||
                    (pdu.AllowedSession & State) == 0)
                {
                    throw new SmppException(SmppErrorCode.ESME_RINVBNDSTS, "Incorrect bind status for given command");
                }
            }
        }

        public void SendResponse(ResponsePDU pdu)
        {
            if (pdu == null) { throw new ArgumentNullException("pdu"); }
            if (!IsAlive)
            {
                throw new TcpIpSessionClosedException("The SMPP server session is closing or closed");
            }
            try
            {
                vTransmitter.Send(pdu);
                RecordActivity();
            }
            catch (Exception ex)
            {
                EndSession(SmppSessionCloseReason.TcpIpSessionError, ex);
                throw;
            }
        }

        public void Close()
        {
            Close(SmppSessionCloseReason.EndSessionCalled);
        }

        public void Close(SmppSessionCloseReason reason)
        {
            SmppSessionState previousState;
            if (!TryBeginClose(reason, null, out previousState)) { return; }
            Task gracefulClose = Task.FromResult(true);
            if (previousState != SmppSessionState.Open && reason != SmppSessionCloseReason.UnbindRequested)
            {
                gracefulClose = Task.Run(new Action(SendGracefulUnbind));
            }
            try
            {
                Task.WhenAny(gracefulClose, Task.Delay(1000)).GetAwaiter().GetResult();
            }
            finally
            {
                ObserveGracefulClose(gracefulClose);
                ForceClose();
            }
        }

        public void EndSession()
        {
            EndSession(SmppSessionCloseReason.EndSessionCalled);
        }

        public void EndSession(SmppSessionCloseReason reason)
        {
            SmppSessionState previousState;
            if (!TryBeginClose(reason, null, out previousState)) { ForceClose(); }
            else { ForceClose(); }
        }

        private bool TryBeginClose(
            SmppSessionCloseReason reason,
            Exception exception,
            out SmppSessionState previousState)
        {
            lock (vTerminalLock)
            {
                previousState = (SmppSessionState)vState;
                if (vTerminalState != 0) { return false; }
                vCloseReason = reason;
                vCloseException = exception;
                vTerminalState = 1;
                Volatile.Write(ref vState, (int)SmppSessionState.Closed);
                return true;
            }
        }

        private void SendGracefulUnbind()
        {
            Unbind unbind = new Unbind(vSmppEncodingService);
            vResponseHandler.Register(unbind);
            try
            {
                vTransmitter.Send(unbind);
                RecordActivity();
                vResponseHandler.WaitResponse(unbind);
            }
            finally
            {
                vResponseHandler.RemovePending(unbind);
            }
        }

        private void ForceClose()
        {
            lock (vTerminalLock)
            {
                if (vForceClosed != 0) { return; }
                vForceClosed = 1;
                Volatile.Write(ref vIsAlive, 0);
                Volatile.Write(ref vState, (int)SmppSessionState.Closed);
            }
            vResponseHandler.ClearPending();
            if (vStreamParser != null) { vStreamParser.Stop(true); }
            if (vTcpIpSession != null)
            {
                vTcpIpSession.SessionClosed -= TcpIpSessionClosedEventHandler;
                vTcpIpSession.EndSession();
            }
            RaiseSessionClosedEvent();
            TerminalClosed?.Invoke(this, vCloseReason, vCloseException);
            vCloseCompletion.TrySetResult(true);
        }

        private void EndSession(SmppSessionCloseReason reason, Exception exception)
        {
            SmppSessionState previousState;
            if (TryBeginClose(reason, exception, out previousState)) { ForceClose(); }
            else { ForceClose(); }
        }

        private void FatalParserErrorCallback(PDUException exception, PDUHeader header, PDU pdu)
        {
            try
            {
                RequestPDU request = pdu as RequestPDU;
                if (request is Outbind)
                {
                    SendResponse(PDU.GenericNack(header, SmppErrorCode.ESME_RINVCMDID, vSmppEncodingService));
                }
                else if (request != null && request.HasResponse)
                {
                    ResponsePDU response = request.CreateDefaultResponce();
                    response.Header.ErrorCode = exception.ErrorCode;
                    SendResponse(response);
                }
                else
                {
                    SendResponse(PDU.GenericNack(header, exception.ErrorCode, vSmppEncodingService));
                }
            }
            catch (Exception sendException)
            {
                _Log.Error("Best-effort parser error response failed", sendException);
            }
            finally
            {
                if (pdu == null) { EndSession(SmppSessionCloseReason.TcpIpSessionError, exception); }
            }
        }

        private void TcpIpSessionClosedEventHandler(object sender, TcpIpSessionClosedEventArgs eventArgs)
        {
            SmppSessionCloseReason reason = eventArgs.Exception != null
                ? SmppSessionCloseReason.TcpIpSessionError
                : SmppSessionCloseReason.TcpIpSessionClosed;
            if (eventArgs.CloseReason == SessionCloseReason.ExceptionThrown)
            {
                reason = SmppSessionCloseReason.TcpIpSessionError;
            }
            EndSession(reason, eventArgs.Exception);
        }

        private void ParserExceptionEventHandler(object sender, ParserExceptionEventArgs eventArgs)
        {
            SmppSessionCloseReason reason = eventArgs.Exception is TcpIpSessionClosedException
                ? SmppSessionCloseReason.TcpIpSessionClosed
                : SmppSessionCloseReason.TcpIpSessionError;
            EndSession(reason, eventArgs.Exception);
        }

        private void PduErrorEventHandler(object sender, PDUErrorEventArgs eventArgs)
        {
            if (PduError == null) { return; }
            foreach (EventHandler<PDUErrorEventArgs> del in PduError.GetInvocationList())
            {
                EventHandler<PDUErrorEventArgs> handler = del;
                Task.Factory.StartNew(() =>
                {
                    try { handler(this, eventArgs); }
                    catch (Exception ex) { _Log.Error("Server PduError handler failed", ex); }
                }, TaskCreationOptions.DenyChildAttach);
            }
        }

        private void RaiseBoundEvent()
        {
            if (Bound == null) { return; }
            foreach (EventHandler<EventArgs> del in Bound.GetInvocationList())
            {
                try { del(this, EventArgs.Empty); }
                catch (Exception ex) { _Log.Error("Server Bound handler failed", ex); }
            }
        }

        private void RaiseHandlerException(Exception exception, RequestPDU request)
        {
            SmppSessionExceptionEventArgs eventArgs = new SmppSessionExceptionEventArgs(exception, request);
            if (HandlerException == null) { return; }
            foreach (EventHandler<SmppSessionExceptionEventArgs> del in HandlerException.GetInvocationList())
            {
                try { del(this, eventArgs); }
                catch (Exception ex) { _Log.Error("Server HandlerException observer failed", ex); }
            }
        }

        private void RaiseSessionClosedEvent()
        {
            SmppSessionClosedEventArgs eventArgs = new SmppSessionClosedEventArgs(vCloseReason, vCloseException);
            if (SessionClosed == null) { return; }
            foreach (EventHandler<SmppSessionClosedEventArgs> del in SessionClosed.GetInvocationList())
            {
                EventHandler<SmppSessionClosedEventArgs> handler = del;
                Task.Factory.StartNew(() =>
                {
                    try { handler(this, eventArgs); }
                    catch (Exception ex) { _Log.Error("Server SessionClosed handler failed", ex); }
                }, TaskCreationOptions.DenyChildAttach);
            }
        }

        internal void RecordActivity()
        {
            Interlocked.Exchange(ref vLastActivityUtcTicks, DateTime.UtcNow.Ticks);
        }

        private static void ObserveGracefulClose(Task task)
        {
            task.ContinueWith(
                completed =>
                {
                    Exception ignored = completed.Exception;
                    if (ignored != null) { _Log.Debug("Graceful server unbind was abandoned or failed", ignored); }
                },
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted,
                TaskScheduler.Default);
        }
        #endregion
    }
}
