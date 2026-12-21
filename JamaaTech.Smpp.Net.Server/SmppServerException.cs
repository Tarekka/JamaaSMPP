using System;

namespace JamaaTech.Smpp.Net.Server
{
    [Serializable]
    public class SmppServerException : Exception
    {
        public SmppServerException(string message) : base(message) { }
        public SmppServerException(string message, Exception innerException)
            : base(message, innerException) { }
    }
}
