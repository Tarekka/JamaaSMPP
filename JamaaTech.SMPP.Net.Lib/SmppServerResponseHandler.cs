using System;
using System.Collections.Generic;
using JamaaTech.Smpp.Net.Lib.Protocol;

namespace JamaaTech.Smpp.Net.Lib
{
    internal sealed class SmppServerResponseHandler : IResponseHandler
    {
        private IResponseHandler vInnerHandler;
        private SmppServerSession vSession;
        private HashSet<uint> vPendingResponses;
        private object vSyncRoot;

        public SmppServerResponseHandler(IResponseHandler innerHandler, SmppServerSession session)
        {
            if (innerHandler == null) { throw new ArgumentNullException("innerHandler"); }
            if (session == null) { throw new ArgumentNullException("session"); }
            vInnerHandler = innerHandler;
            vSession = session;
            vPendingResponses = new HashSet<uint>();
            vSyncRoot = new object();
        }

        public int DefaultResponseTimeout
        {
            get { return vInnerHandler.DefaultResponseTimeout; }
        }

        public int Count
        {
            get { return vInnerHandler.Count; }
        }

        public void Register(RequestPDU request)
        {
            lock (vSyncRoot) { vPendingResponses.Add(request.Header.SequenceNumber); }
        }

        public void RemovePending(RequestPDU request)
        {
            lock (vSyncRoot) { vPendingResponses.Remove(request.Header.SequenceNumber); }
        }

        public void ClearPending()
        {
            lock (vSyncRoot) { vPendingResponses.Clear(); }
        }

        public void Handle(ResponsePDU pdu)
        {
            vSession.RecordActivity();
            lock (vSyncRoot)
            {
                if (!vPendingResponses.Remove(pdu.Header.SequenceNumber))
                {
                    return;
                }
            }
            vInnerHandler.Handle(pdu);
        }

        public ResponsePDU WaitResponse(RequestPDU pdu)
        {
            return vInnerHandler.WaitResponse(pdu);
        }

        public ResponsePDU WaitResponse(RequestPDU pdu, int timeOut)
        {
            return vInnerHandler.WaitResponse(pdu, timeOut);
        }
    }
}
