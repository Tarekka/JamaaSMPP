using System;
using JamaaTech.Smpp.Net.Lib;
using JamaaTech.Smpp.Net.Lib.Protocol;

namespace JamaaTech.Smpp.Net.Server
{
    public class SmppServerSessionEventArgs : EventArgs
    {
        public SmppServerSessionEventArgs(SmppServerSession session)
        {
            Session = session;
        }

        public SmppServerSession Session { get; private set; }
    }

    public class SmppServerBindRequestEventArgs : EventArgs
    {
        public SmppServerBindRequestEventArgs(
            SmppServerSession session,
            BindRequest request,
            BindResponse response)
        {
            Session = session;
            Request = request;
            Response = response;
        }

        public SmppServerSession Session { get; private set; }
        public BindRequest Request { get; private set; }
        public BindResponse Response { get; set; }
    }

    public class SmppServerRequestEventArgs : EventArgs
    {
        public SmppServerRequestEventArgs(
            SmppServerSession session,
            RequestPDU request,
            ResponsePDU response)
        {
            Session = session;
            Request = request;
            Response = response;
        }

        public SmppServerSession Session { get; private set; }
        public RequestPDU Request { get; private set; }
        public ResponsePDU Response { get; set; }
    }

    public class SmppServerDisconnectedEventArgs : EventArgs
    {
        public SmppServerDisconnectedEventArgs(
            SmppServerSession session,
            SmppSessionCloseReason reason,
            Exception exception)
        {
            Session = session;
            Reason = reason;
            Exception = exception;
        }

        public SmppServerSession Session { get; private set; }
        public SmppSessionCloseReason Reason { get; private set; }
        public Exception Exception { get; private set; }
    }

    public class SmppServerErrorEventArgs : EventArgs
    {
        public SmppServerErrorEventArgs(Exception exception, SmppServerSession session)
        {
            Exception = exception;
            Session = session;
        }

        public Exception Exception { get; private set; }
        public SmppServerSession Session { get; private set; }
    }

    public class SmppServerPduErrorEventArgs : EventArgs
    {
        public SmppServerPduErrorEventArgs(
            SmppServerSession session,
            PDUErrorEventArgs errorEventArgs)
        {
            Session = session;
            Exception = errorEventArgs.Exception;
            ByteDump = errorEventArgs.ByteDump;
            Header = errorEventArgs.Header;
            Pdu = errorEventArgs.Pdu;
        }

        public SmppServerSession Session { get; private set; }
        public PDUException Exception { get; private set; }
        public byte[] ByteDump { get; private set; }
        public PDUHeader Header { get; private set; }
        public PDU Pdu { get; private set; }
    }

    public class SmppServerStateChangedEventArgs : EventArgs
    {
        public SmppServerStateChangedEventArgs(bool started)
        {
            Started = started;
        }

        public bool Started { get; private set; }
    }
}
