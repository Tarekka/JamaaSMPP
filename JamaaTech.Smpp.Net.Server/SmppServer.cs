using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using JamaaTech.Smpp.Net.Lib;
using JamaaTech.Smpp.Net.Lib.Protocol;

namespace JamaaTech.Smpp.Net.Server
{
    public class SmppServer : IDisposable
    {
        private static readonly global::Common.Logging.ILog _Log =
            global::Common.Logging.LogManager.GetLogger(System.Reflection.MethodBase.GetCurrentMethod().DeclaringType);

        private enum LifecycleState
        {
            Stopped,
            Starting,
            Started,
            Stopping,
            Disposed
        }

        private const int CloseBudgetMilliseconds = 1250;
        private const int TerminalBudgetMilliseconds = 1000;

        private object vSyncRoot;
        private object vRestartLock;
        private LifecycleState vLifecycleState;
        private int vGeneration;
        private long vNextSessionId;
        private TcpListener vListener;
        private Task vAcceptTask;
        private System.Threading.Timer vSweeper;
        private int vSweeping;
        private int vAcceptFailures;
        private Exception vLastException;
        private ConcurrentDictionary<long, SmppServerSession> vSessions;
        private SmppServerProperties vProperties;

        public SmppServer()
        {
            vSyncRoot = new object();
            vRestartLock = new object();
            vSessions = new ConcurrentDictionary<long, SmppServerSession>();
            vProperties = new SmppServerProperties();
        }

        public event EventHandler<SmppServerBindRequestEventArgs> BindRequestReceived;
        public event EventHandler<SmppServerRequestEventArgs> RequestReceived;
        public event EventHandler<SmppServerSessionEventArgs> ClientConnected;
        public event EventHandler<SmppServerSessionEventArgs> ClientBound;
        public event EventHandler<SmppServerDisconnectedEventArgs> ClientDisconnected;
        public event EventHandler<SmppServerPduErrorEventArgs> PduError;
        public event EventHandler<SmppServerErrorEventArgs> ServerError;
        public event EventHandler<SmppServerStateChangedEventArgs> StateChanged;

        public SmppServerProperties Properties
        {
            get { return vProperties; }
        }

        public bool Started
        {
            get
            {
                lock (vSyncRoot) { return vLifecycleState == LifecycleState.Started; }
            }
        }

        public SmppServerSession[] Sessions
        {
            get { return vSessions.Values.ToArray(); }
        }

        public int SessionCount
        {
            get { return vSessions.Count; }
        }

        public Exception LastException
        {
            get { return Volatile.Read(ref vLastException); }
        }

        public void Start()
        {
            int generation;
            lock (vSyncRoot)
            {
                if (vLifecycleState == LifecycleState.Disposed)
                {
                    throw new ObjectDisposedException(nameof(SmppServer));
                }
                if (vLifecycleState == LifecycleState.Started) { return; }
                if (vLifecycleState != LifecycleState.Stopped)
                {
                    throw new InvalidOperationException("The server start/stop transition is already in progress.");
                }
                ValidateProperties();
                vLifecycleState = LifecycleState.Starting;
                generation = ++vGeneration;
            }

            TcpListener listener = new TcpListener(vProperties.IPAddress, vProperties.Port);
            try
            {
                listener.Start(vProperties.Backlog);
                lock (vSyncRoot)
                {
                    if (generation != vGeneration || vLifecycleState != LifecycleState.Starting)
                    {
                        listener.Stop();
                        return;
                    }
                    vListener = listener;
                    vProperties.BoundPort = ((IPEndPoint)listener.LocalEndpoint).Port;
                    vLifecycleState = LifecycleState.Started;
                    vAcceptFailures = 0;
                    vSweeper = new System.Threading.Timer(SweepSessions, generation, 250, 250);
                    vAcceptTask = Task.Run(() => AcceptLoop(listener, generation));
                    ObserveAcceptTask(vAcceptTask);
                }
                QueueEvent(StateChanged, new SmppServerStateChangedEventArgs(true));
            }
            catch (Exception ex)
            {
                try { listener.Stop(); }
                catch { }
                lock (vSyncRoot)
                {
                    if (generation == vGeneration)
                    {
                        vLifecycleState = LifecycleState.Stopped;
                        vListener = null;
                        vProperties.BoundPort = 0;
                    }
                }
                SmppServerException serverException = ex as SmppServerException ??
                    new SmppServerException("Failed to start the SMPP listener.", ex);
                Volatile.Write(ref vLastException, serverException);
                QueueEvent(ServerError, new SmppServerErrorEventArgs(serverException, null));
                throw serverException;
            }
        }

        public void Shutdown()
        {
            TcpListener listener;
            System.Threading.Timer sweeper;
            SmppServerSession[] sessions;
            int generation;
            lock (vSyncRoot)
            {
                if (vLifecycleState == LifecycleState.Stopped ||
                    vLifecycleState == LifecycleState.Disposed ||
                    vLifecycleState == LifecycleState.Stopping)
                {
                    return;
                }
                vLifecycleState = LifecycleState.Stopping;
                generation = ++vGeneration;
                listener = vListener;
                sweeper = vSweeper;
                vListener = null;
                vSweeper = null;
                vProperties.BoundPort = 0;
                sessions = vSessions.Values.ToArray();
            }

            try { listener?.Stop(); }
            catch (Exception ex) { _Log.Debug("Listener stop failed during server shutdown", ex); }
            try { sweeper?.Dispose(); }
            catch (Exception ex) { _Log.Debug("Sweeper disposal failed during server shutdown", ex); }

            Task[] closeTasks = sessions
                .Select(session => Task.Run(() =>
                {
                    try { session.Close(SmppSessionCloseReason.ServerShutdown); }
                    catch (Exception) { throw; }
                }))
                .ToArray();
            foreach (Task closeTask in closeTasks) { ObserveCloseTask(closeTask); }

            try
            {
                Task.WhenAny(Task.WhenAll(closeTasks), Task.Delay(CloseBudgetMilliseconds))
                    .GetAwaiter().GetResult();
            }
            finally
            {
                SmppServerSession[] remainingSessions = vSessions.Values.ToArray();
                Parallel.ForEach(remainingSessions, session =>
                {
                    try { session.EndSession(SmppSessionCloseReason.ServerShutdown); }
                    catch (Exception ex) { _Log.Debug("Forced session close failed during shutdown", ex); }
                });
                Task terminalTask = Task.WhenAll(remainingSessions.Select(session => session.CloseCompletion));
                Task.WhenAny(terminalTask, Task.Delay(TerminalBudgetMilliseconds)).GetAwaiter().GetResult();
            }

            lock (vSyncRoot)
            {
                if (generation == vGeneration && vLifecycleState == LifecycleState.Stopping)
                {
                    vLifecycleState = LifecycleState.Stopped;
                }
            }
            QueueEvent(StateChanged, new SmppServerStateChangedEventArgs(false));
        }

        public void Restart()
        {
            lock (vRestartLock)
            {
                Shutdown();
                Start();
            }
        }

        public void Dispose()
        {
            lock (vSyncRoot)
            {
                if (vLifecycleState == LifecycleState.Disposed) { return; }
            }
            Shutdown();
            lock (vSyncRoot)
            {
                vLifecycleState = LifecycleState.Disposed;
                vGeneration++;
                vProperties.BoundPort = 0;
            }
        }

        private void ValidateProperties()
        {
            if (vProperties.IPAddress == null)
            {
                throw new InvalidOperationException("An IP address must be assigned to SmppServerProperties.IPAddress.");
            }
            if (vProperties.SmppEncodingService == null)
            {
                throw new InvalidOperationException("An SmppEncodingService must be assigned before starting the server.");
            }
            if (vProperties.MaxConnections < 0 || vProperties.BindTimeout < 0 || vProperties.IdleTimeout < 0)
            {
                throw new InvalidOperationException("Connection and timeout limits cannot be negative.");
            }
            if (vProperties.MaxPduLength < 16)
            {
                throw new InvalidOperationException("MaxPduLength cannot be less than the 16-byte SMPP header.");
            }
            if (vProperties.Backlog <= 0 || vProperties.DefaultResponseTimeout <= 0)
            {
                throw new InvalidOperationException("Backlog and DefaultResponseTimeout must be greater than zero.");
            }
        }

        private async Task AcceptLoop(TcpListener listener, int generation)
        {
            while (true)
            {
                Socket socket = null;
                try
                {
                    lock (vSyncRoot)
                    {
                        if (generation != vGeneration || vLifecycleState != LifecycleState.Started) { return; }
                    }
                    socket = await listener.AcceptSocketAsync().ConfigureAwait(false);
                    Interlocked.Exchange(ref vAcceptFailures, 0);
                    lock (vSyncRoot)
                    {
                        if (generation != vGeneration || vLifecycleState != LifecycleState.Started)
                        {
                            socket.Dispose();
                            return;
                        }
                    }
                    if (vProperties.MaxConnections > 0 && vSessions.Count >= vProperties.MaxConnections)
                    {
                        socket.Dispose();
                        continue;
                    }

                    IResponseHandler responseHandler = ResponseHandlerFactory.Create(new ResponseHandlerOptions
                    {
                        Implementation = "concurrent",
                        DefaultResponseTimeout = vProperties.DefaultResponseTimeout
                    });
                    SmppServerSession session = null;
                    try
                    {
                        session = SmppServerSession.Create(
                            socket,
                            Interlocked.Increment(ref vNextSessionId),
                            vProperties.SmppEncodingService,
                            responseHandler,
                            vProperties.MaxPduLength,
                            vProperties.DefaultResponseTimeout);
                        WireSession(session);
                        bool rejected = false;
                        lock (vSyncRoot)
                        {
                            if (generation != vGeneration || vLifecycleState != LifecycleState.Started)
                            {
                                rejected = true;
                            }
                            else if (vProperties.MaxConnections > 0 && vSessions.Count >= vProperties.MaxConnections)
                            {
                                rejected = true;
                            }
                            else
                            {
                                vSessions.TryAdd(session.SessionId, session);
                                QueueEvent(ClientConnected, new SmppServerSessionEventArgs(session));
                            }
                        }
                        if (rejected)
                        {
                            session.EndSession(SmppSessionCloseReason.ServerShutdown);
                            continue;
                        }
                        session.Start();
                    }
                    catch (Exception ex)
                    {
                        try { session?.EndSession(SmppSessionCloseReason.TcpIpSessionError); }
                        catch { }
                        socket.Dispose();
                        ReportServerError(ex, session);
                    }
                }
                catch (SocketException ex)
                {
                    if (ShutdownWasRequested(generation)) { return; }
                    socket?.Dispose();
                    ReportServerError(ex, null);
                    int failures = Interlocked.Increment(ref vAcceptFailures);
                    if (failures >= 3 || !CanContinueAccepting(ex))
                    {
                        await StopAfterFatalAcceptError(generation).ConfigureAwait(false);
                        return;
                    }
                }
                catch (ObjectDisposedException)
                {
                    if (ShutdownWasRequested(generation)) { return; }
                    socket?.Dispose();
                    await StopAfterFatalAcceptError(generation).ConfigureAwait(false);
                    return;
                }
                catch (Exception ex)
                {
                    if (ShutdownWasRequested(generation)) { return; }
                    socket?.Dispose();
                    ReportServerError(ex, null);
                    await StopAfterFatalAcceptError(generation).ConfigureAwait(false);
                    return;
                }
            }
        }

        private void WireSession(SmppServerSession session)
        {
            session.PduReceived += SessionPduReceived;
            session.Bound += SessionBound;
            session.PduError += SessionPduError;
            session.HandlerException += SessionHandlerException;
            session.TerminalClosed += SessionTerminalClosed;
        }

        private void SessionPduReceived(object sender, PduReceivedEventArgs eventArgs)
        {
            SmppServerSession session = (SmppServerSession)sender;
            BindRequest bindRequest = eventArgs.Request as BindRequest;
            if (bindRequest != null)
            {
                BindResponse response = eventArgs.Response as BindResponse;
                if (response == null) { return; }
                response.SystemID = vProperties.SystemID;
                if (BindRequestReceived == null)
                {
                    response.Header.ErrorCode = SmppErrorCode.ESME_RBINDFAIL;
                    return;
                }
                SmppServerBindRequestEventArgs args = new SmppServerBindRequestEventArgs(
                    session, bindRequest, response);
                BindRequestReceived(this, args);
                eventArgs.Response = args.Response;
                return;
            }

            if (RequestReceived == null)
            {
                ApplyFailClosedResponse(eventArgs.Request, eventArgs.Response);
                return;
            }
            SmppServerRequestEventArgs requestArgs = new SmppServerRequestEventArgs(
                session, eventArgs.Request, eventArgs.Response);
            RequestReceived(this, requestArgs);
            eventArgs.Response = requestArgs.Response;
        }

        private static void ApplyFailClosedResponse(RequestPDU request, ResponsePDU response)
        {
            if (response == null) { return; }
            SmppErrorCode errorCode;
            if (request is SubmitSm) { errorCode = SmppErrorCode.ESME_RSUBMITFAIL; }
            else if (request is DataSm) { errorCode = SmppErrorCode.ESME_RSYSERR; }
            else if (request is QuerySm) { errorCode = SmppErrorCode.ESME_RQUERYFAIL; }
            else if (request is CancelSm) { errorCode = SmppErrorCode.ESME_RCANCELFAIL; }
            else if (request is ReplaceSm) { errorCode = SmppErrorCode.ESME_RREPLACEFAIL; }
            else { errorCode = SmppErrorCode.ESME_RSYSERR; }
            response.Header.ErrorCode = errorCode;
        }

        private void SessionBound(object sender, EventArgs eventArgs)
        {
            QueueEvent(ClientBound, new SmppServerSessionEventArgs((SmppServerSession)sender));
        }

        private void SessionPduError(object sender, PDUErrorEventArgs eventArgs)
        {
            QueueEvent(PduError, new SmppServerPduErrorEventArgs((SmppServerSession)sender, eventArgs));
        }

        private void SessionHandlerException(object sender, SmppSessionExceptionEventArgs eventArgs)
        {
            ReportServerError(eventArgs.Exception, (SmppServerSession)sender);
        }

        private void SessionTerminalClosed(
            SmppServerSession session,
            SmppSessionCloseReason reason,
            Exception exception)
        {
            SmppServerSession existing;
            if (!vSessions.TryRemove(session.SessionId, out existing) ||
                !Object.ReferenceEquals(existing, session))
            {
                return;
            }
            QueueEvent(ClientDisconnected, new SmppServerDisconnectedEventArgs(session, reason, exception));
        }

        private void SweepSessions(object state)
        {
            int generation = (int)state;
            if (Interlocked.CompareExchange(ref vSweeping, 1, 0) != 0) { return; }
            try
            {
                lock (vSyncRoot)
                {
                    if (generation != vGeneration || vLifecycleState != LifecycleState.Started) { return; }
                }
                DateTime utcNow = DateTime.UtcNow;
                foreach (SmppServerSession session in vSessions.Values.ToArray())
                {
                    try
                    {
                        SmppSessionState sessionState = session.State;
                        if (sessionState == SmppSessionState.Open &&
                            vProperties.BindTimeout > 0 &&
                            utcNow - session.ConnectedUtc > TimeSpan.FromMilliseconds(vProperties.BindTimeout))
                        {
                            session.EndSession(SmppSessionCloseReason.BindTimeout);
                        }
                        else if (sessionState != SmppSessionState.Open &&
                            sessionState != SmppSessionState.Closed &&
                            vProperties.IdleTimeout > 0 &&
                            utcNow - session.LastActivityUtc > TimeSpan.FromMilliseconds(vProperties.IdleTimeout))
                        {
                            session.EndSession(SmppSessionCloseReason.IdleTimeout);
                        }
                    }
                    catch (Exception ex)
                    {
                        ReportServerError(ex, session);
                    }
                }
            }
            finally
            {
                Volatile.Write(ref vSweeping, 0);
            }
        }

        private bool ShutdownWasRequested(int generation)
        {
            lock (vSyncRoot)
            {
                return generation != vGeneration || vLifecycleState != LifecycleState.Started;
            }
        }

        private static bool CanContinueAccepting(SocketException exception)
        {
            return exception.SocketErrorCode == SocketError.ConnectionReset ||
                exception.SocketErrorCode == SocketError.Interrupted;
        }

        private async Task StopAfterFatalAcceptError(int generation)
        {
            lock (vSyncRoot)
            {
                if (generation != vGeneration || vLifecycleState != LifecycleState.Started) { return; }
            }
            Shutdown();
            await Task.CompletedTask.ConfigureAwait(false);
        }

        private void ReportServerError(Exception exception, SmppServerSession session)
        {
            Volatile.Write(ref vLastException, exception);
            QueueEvent(ServerError, new SmppServerErrorEventArgs(exception, session));
        }

        private void QueueEvent<TArgs>(EventHandler<TArgs> eventHandler, TArgs eventArgs)
            where TArgs : EventArgs
        {
            if (eventHandler == null) { return; }
            foreach (EventHandler<TArgs> del in eventHandler.GetInvocationList())
            {
                EventHandler<TArgs> handler = del;
                Task.Factory.StartNew(() =>
                {
                    try { handler(this, eventArgs); }
                    catch (Exception ex)
                    {
                        Volatile.Write(ref vLastException, ex);
                        _Log.Error("SmppServer event handler failed", ex);
                    }
                }, TaskCreationOptions.DenyChildAttach);
            }
        }

        private void ObserveAcceptTask(Task task)
        {
            task.ContinueWith(
                completed =>
                {
                    Exception ignored = completed.Exception;
                    if (ignored != null) { _Log.Error("SmppServer accept loop failed", ignored); }
                },
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted,
                TaskScheduler.Default);
        }

        private static void ObserveCloseTask(Task task)
        {
            task.ContinueWith(
                completed =>
                {
                    Exception ignored = completed.Exception;
                    if (ignored != null) { _Log.Debug("Graceful server session close failed", ignored); }
                },
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted,
                TaskScheduler.Default);
        }
    }
}
