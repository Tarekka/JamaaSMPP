/************************************************************************
 * Copyright (C) 2007 Jamaa Technologies
 *
 * This file is part of Jamaa SMPP Library.
 *
 * Jamaa SMPP Library is free software. You can redistribute it and/or modify
 * it under the terms of the Microsoft Reciprocal License (Ms-RL)
 *
 * You should have received a copy of the Microsoft Reciprocal License
 * along with Jamaa SMPP Library; See License.txt for more details.
 *
 * Author: Benedict J. Tesha
 * benedict.tesha@jamaatech.com, www.jamaatech.com
 *
 ************************************************************************/

using System;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;

namespace JamaaTech.Smpp.Net.Lib.Networking
{
    /// <summary>
    /// Encapsulates an open TCP/IP session with a remote host.
    /// </summary>
    public class TcpIpSession
    {
        #region Variables
        /// <summary>
        /// The underlying socket used for sending and receiving data
        /// </summary>
        protected Socket vSocket;
        /// <summary>
        /// The type of session this instance represents
        /// </summary>
        private SessionType vSessionType;
        /// <summary>
        /// True if the connection is open or false otherwise
        /// </summary>
        private bool vIsAlive;
        /// <summary>
        /// Lock this variable when access the vIsAlive variable
        /// </summary>
        private object vSyncRoot;
        /// <summary>
        /// Properties for this instance
        /// </summary>
        private TcpIpSessionProperties vProperties;
        /// <summary>
        /// Serializes complete PDU writes across synchronous and asynchronous senders.
        /// </summary>
        private SemaphoreSlim vSendLock;
        #endregion

        #region Constructors
        /// <summary>
        /// Initializes a new instance of TcpIpSession
        /// </summary>
        /// <param name="socket">A TCP/IP socket to be used by for sending and receiving data</param>
        /// <param name="sessionType">The type of session this instance represents</param>
        internal TcpIpSession(Socket socket, SessionType sessionType)
        {
            if (socket == null) { throw new ArgumentNullException("socket"); }
            vSocket = socket;
            vSessionType = sessionType;
            vSyncRoot = new object();
            vSendLock = new SemaphoreSlim(1, 1);
        }
        #endregion

        #region Events
        public event EventHandler<TcpIpSessionClosedEventArgs> SessionClosed;

        public event EventHandler<TcpIpSessionExceptionEventArgs> SessionException;
        #endregion

        #region Properties
        public TcpIpSessionProperties Properties
        {
            get { return vProperties; }
        }

        public SessionType SessionType
        {
            get { return vSessionType; }
        }

        public bool IsAlive
        {
            get { lock (vSyncRoot) { return vIsAlive; } }
        }

        #endregion

        #region Methods
        #region Helper Methods
        /// <summary>
        /// Handles exceptions thrown during a call to <see cref="OpenClientSession"/> method
        /// </summary>
        /// <param name="exception">The exception to handle</param>
        private static void HandleConnectionException(SocketException exception)
        {
            /*
             * This method checks for conditions that are likely to occur
             * when connecting to a remote host.
             * Such conditions might only be temporary and due to the following situations:
             * - The remote host has no specified port in a listening state
             * - The specified host is not reachable
             * - The network is down
             * - The route to the destination network is not known
             * - The route to the destination host is not known
             * - Connection request to the remote host timed out
             */
            switch (exception.NativeErrorCode)
            {
                case 10050: //WSAENETDOWN -- The network is down
                case 10051: //WSAENETUNREACH -- The network is unreachable
                case 10060: //WSAETIMEDOUT -- Connection time out
                case 10061: //WSAECONNREFUSED -- No specified port is in a listening state on the remote machine
                case 10064: //WSAHOSTDOWN -- The remote host is down
                case 10065: //WSAHOSTUNREACH -- The remote host is unreachable
                case 11001: //WSAHOST_NOT_FOUND -- Host not found, no such host is known
                    //Wrap this exception in a TcpIpConnectionException exception and throw
                    throw new TcpIpConnectionException(exception);
                default:
                    //For any other error code not listed, throw TcpIpException exception
                    TcpIpException.WrapAndThrow(exception);
                    break;
            }
        }
        /// <summary>
        /// Handles exceptions thrown during a call to methods/properties other than <see cref="OpenClientSession"/>
        /// method
        /// </summary>
        /// <param name="exception"></param>
        private void HandleException(SocketException exception)
        {
            /*
             * This method should be called not more than once per session.
             * This rule is kept deliberately to prevent duplicate events
             * from multiple threads encountering exceptions almost at the same time.
             */
            lock (vSyncRoot)
            {
                if (!vIsAlive) { WrapAndThrow(exception); }
            }
            /*
             * If an exception is thrown during sending or receiving data operation
             * this session cannot be guaranteed to be stable enough to serve subsequent requests
             * as some infromation might have been lost when exception was thrown.
             *
             * We therefore shutdown this session so that any subsequent requests are denied.
             */
            bool firstTransition = TerminateSession(SessionCloseReason.ExceptionThrown, exception);
            if (firstTransition) { RaiseSessionExceptionEvent(exception); }
            WrapAndThrow(exception);

        }

        private void WrapAndThrow(SocketException exception)
        {
            /*
             * This code checks for error codes that a likely to be caused
             * by a failure in connection to a remote host.
             * Such situations will render the session incapable to serve
             * any subsequent requests.
             */
            switch (exception.NativeErrorCode)
            {
                case 10050: //WSAENETDOWN -- Network is down
                case 10052: //WSAENETRESET -- Connection broken due to failure in connection
                case 10053: //WSAECONNABORTED -- Connection was aborted by a software in the host machine
                case 10054: //WSAECONNRESET -- Remote host forcebly closed connection
                case 10057: //WSAENOTCONN -- Socket is not connected
                case 10064: //WSAHOSTDOWN -- Remote host is down
                case 10101: //WSAEDISCON -- Remote party has called a graceful shutdown
                    //Wrap this exception in a new exception
                    throw new TcpIpSessionClosedException(exception);
                default:
                    //Rethrow the original exception
                    TcpIpException.WrapAndThrow(exception);
                    break;
            }
        }
        /// <summary>
        /// Creates a TCP/IP socket with default options
        /// </summary>
        /// <returns>A TCP/IP socket with default properties</returns>
        private static Socket CreateClientSocket()
        {
            Socket socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
            ApplySocketOptions(socket);
            return socket;
        }

        private static void ApplySocketOptions(Socket socket)
        {
            socket.NoDelay = true;
            socket.LingerState.Enabled = false;
            socket.SendBufferSize = 1024;
            socket.ReceiveBufferSize = 4 * 1024;
            socket.SendTimeout = 0;
            socket.ReceiveTimeout = 0;
        }
        /// <summary>
        /// Check if this session can be used, that is if the connection is alive otherwise an TcpIpConnectionException is thrown
        /// </summary>
        private void CheckSession()
        {
            lock (vSyncRoot)
            {
                if (!vIsAlive) { throw new TcpIpSessionClosedException("TCP/IP session cannot send or receive data because it has been shutdown"); }
            }
        }

        private void RaiseSessionClosedEvent(SessionCloseReason reason, Exception ex)
        {
            if (SessionClosed == null) { return; }
            var delegates = SessionClosed.GetInvocationList();
            foreach (EventHandler<TcpIpSessionClosedEventArgs> del in delegates)
            {
                if (del == null) continue;
                Task.Factory.StartNew(() => 
                {
                    try
                    {
                        del.Invoke(this, new TcpIpSessionClosedEventArgs(reason, ex));
                    }
                    catch (Exception eventEx)
                    {
                        // Log the exception but don't let it propagate to avoid crashing the application
                        // Note: We can't use _Log here as it might not be available in this context
                        System.Diagnostics.Debug.WriteLine($"Exception in TcpIpSession SessionClosed event handler: {eventEx.Message}");
                    }
                }, TaskCreationOptions.DenyChildAttach);
            }
        }

        private void RaiseSessionExceptionEvent(Exception ex)
        {
            if (SessionException == null) { return; }
            foreach (EventHandler<TcpIpSessionExceptionEventArgs> del in SessionException.GetInvocationList())
            {
                Task.Factory.StartNew(() => 
                {
                    try
                    {
                        del.Invoke(this, new TcpIpSessionExceptionEventArgs(ex));
                    }
                    catch (Exception eventEx)
                    {
                        // Log the exception but don't let it propagate to avoid crashing the application
                        System.Diagnostics.Debug.WriteLine($"Exception in TcpIpSession SessionException event handler: {eventEx.Message}");
                    }
                }, TaskCreationOptions.DenyChildAttach);
            }
        }

        #endregion

        #region Public Methods
        public void Send(byte[] buffer)
        {
            SendRange(buffer, 0, buffer.Length);
        }

        public void Send(byte[] buffer, int start, int length)
        {
            SendRange(buffer, start, length);
        }

        private void SendRange(byte[] buffer, int start, int length)
        {
            CheckSession();
            vSendLock.Wait();
            try
            {
                int bytesSent = 0;
                while (bytesSent < length)
                {
                    int count = vSocket.Send(buffer, start + bytesSent, length - bytesSent, SocketFlags.None);
                    if (count <= 0)
                    {
                        throw new SocketException((int)SocketError.ConnectionReset);
                    }
                    bytesSent += count;
                }
            }
            catch (SocketException ex)
            {
                HandleException(ex);
            }
            catch (ObjectDisposedException ex)
            {
                HandleDisposedException(ex);
            }
            finally
            {
                vSendLock.Release();
            }
        }

        public Task SendAsync(byte[] buffer, CancellationToken cancellationToken = default)
        {
            return SendRangeAsync(buffer, 0, buffer.Length, cancellationToken);
        }

        /// <summary>
        /// Sends the requested range completely. The cancellation token can cancel waiting
        /// for this session's send lock, but cannot cancel a socket send already in flight.
        /// </summary>
        public Task SendAsync(byte[] buffer, int start, int length, CancellationToken cancellationToken = default)
        {
            return SendRangeAsync(buffer, start, length, cancellationToken);
        }

        private async Task SendRangeAsync(byte[] buffer, int start, int length, CancellationToken cancellationToken)
        {
            CheckSession();
            await vSendLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                int bytesSent = 0;
                while (bytesSent < length)
                {
                    int count = await vSocket.SendAsync(
                        new ArraySegment<byte>(buffer, start + bytesSent, length - bytesSent),
                        SocketFlags.None).ConfigureAwait(false);
                    if (count <= 0)
                    {
                        throw new SocketException((int)SocketError.ConnectionReset);
                    }
                    bytesSent += count;
                }
            }
            catch (SocketException ex)
            {
                HandleException(ex);
            }
            catch (ObjectDisposedException ex)
            {
                HandleDisposedException(ex);
            }
            finally
            {
                vSendLock.Release();
            }
        }

        public int Receive(byte[] buffer)
        {
            CheckSession();
            try { return vSocket.Receive(buffer); }
            catch (SocketException ex)
            {
                HandleException(ex);
                throw;
            }
            catch (ObjectDisposedException ex)
            {
                HandleDisposedException(ex);
                throw;
            }
        }

        public int Receive(byte[] buffer, int start, int length)
        {
            CheckSession();
            try
            {
                int received = vSocket.Receive(buffer, start, length, SocketFlags.None);
                //If underlying socket returns zero bytes, close this session
                //as this indicates a closed socket connection by the remote host.
                if (received == 0)
                {
                    TerminateSession(SessionCloseReason.SocketShutdown, null);
                }
                return received;
            }
            catch (SocketException ex)
            {
                HandleException(ex);
                throw;
            }
            catch (ObjectDisposedException ex)
            {
                HandleDisposedException(ex);
                throw;
            }
        }

        public void EndSession()
        {
            TerminateSession(SessionCloseReason.EndSessionCalled, null);
        }

        private void HandleDisposedException(ObjectDisposedException exception)
        {
            TerminateSession(SessionCloseReason.EndSessionCalled, exception);
            throw new TcpIpSessionClosedException(exception);
        }

        private bool TerminateSession(SessionCloseReason reason, Exception exception)
        {
            lock (vSyncRoot)
            {
                if (!vIsAlive) { return false; }
                vIsAlive = false;
            }
            try
            {
                vSocket.Shutdown(SocketShutdown.Both);
            }
            catch (Exception ex)
            {
                System.Diagnostics.Debug.WriteLine("TCP/IP session shutdown failed during close: {0}", ex.Message);
            }
            try
            {
                vSocket.Disconnect(false);
            }
            catch (Exception ex)
            {
                System.Diagnostics.Debug.WriteLine("TCP/IP session disconnect failed during close: {0}", ex.Message);
            }
            try
            {
                vSocket.Close();
            }
            catch (Exception ex)
            {
                System.Diagnostics.Debug.WriteLine("TCP/IP session close failed during close: {0}", ex.Message);
            }
            RaiseSessionClosedEvent(reason, exception);
            return true;
        }

        /// <summary>
        /// Wraps an accepted socket in a server-side TCP/IP session.
        /// The caller retains ownership only until this method returns successfully.
        /// </summary>
        /// <param name="socket">An accepted, connected socket.</param>
        /// <returns>A live server-side session.</returns>
        public static TcpIpSession OpenServerSession(Socket socket)
        {
            if (socket == null) { throw new ArgumentNullException("socket"); }
            try
            {
                ApplySocketOptions(socket);
                TcpIpSession session = new TcpIpSession(socket, SessionType.Server);
                session.vProperties = new TcpIpSessionProperties(socket);
                session.vIsAlive = true;
                return session;
            }
            catch
            {
                socket.Dispose();
                throw;
            }
        }

        /// <summary>
        /// Establishes a TCP/IP session with a remote host. The host is specified by an IP address and a port number
        /// </summary>
        /// <param name="ipAddress">The IP address of the remote host</param>
        /// <param name="port">The port number of the remote host</param>
        /// <returns>A TCP/IP session</returns>
        public static TcpIpSession OpenClientSession(IPAddress ipAddress, int port)
        {
            Socket socket = CreateClientSocket(); //Creates a socket to be used as client
            try { socket.Connect(ipAddress, port); } //Connect to the server of the specified ipAddress on the specified port
            catch (SocketException ex) { HandleConnectionException(ex); }
            TcpIpSession session = new TcpIpSession(socket, SessionType.Client);
            session.vProperties = new TcpIpSessionProperties(socket);
            session.vIsAlive = true;
            return session;
        }

        public static TcpIpSession OpenClientSession(EndPoint endPoint)
        {
            Socket socket = CreateClientSocket(); //Creates a socket to be used for client connection
            try { socket.Connect(endPoint); }
            catch (SocketException ex) { HandleConnectionException(ex); }
            TcpIpSession session = new TcpIpSession(socket, SessionType.Client);
            session.vProperties = new TcpIpSessionProperties(socket);
            session.vIsAlive = true;
            return session;
        }

        public static TcpIpSession OpenClientSession(IPAddress[] addresses, int port)
        {
            Socket socket = CreateClientSocket(); //Creates a socket to be used for client connection
            try { socket.Connect(addresses, port); }
            catch (SocketException ex) { HandleConnectionException(ex); }
            TcpIpSession session = new TcpIpSession(socket, SessionType.Client);
            session.vProperties = new TcpIpSessionProperties(socket);
            session.vIsAlive = true;
            return session;
        }

        public static TcpIpSession OpenClientSession(string hostName, int port)
        {
            Socket socket = CreateClientSocket(); //Creates a socket to be used as client
            try { socket.Connect(hostName, port); } //Connect to the specified host on the specified port
            catch (SocketException ex) { HandleConnectionException(ex); }
            TcpIpSession session = new TcpIpSession(socket, SessionType.Client);
            session.vProperties = new TcpIpSessionProperties(socket);
            session.vIsAlive = true;
            return session;
        }
        #endregion
        #endregion
    }
}
