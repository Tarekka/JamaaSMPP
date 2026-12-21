using System;
using JamaaTech.Smpp.Net.Lib.Protocol;

namespace JamaaTech.Smpp.Net.Lib
{
    public class SmppSessionExceptionEventArgs : EventArgs
    {
        private Exception vException;
        private RequestPDU vRequest;

        public SmppSessionExceptionEventArgs(Exception exception, RequestPDU request)
        {
            vException = exception;
            vRequest = request;
        }

        public Exception Exception
        {
            get { return vException; }
        }

        public RequestPDU Request
        {
            get { return vRequest; }
        }
    }
}
