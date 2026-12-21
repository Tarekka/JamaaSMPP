using System;
using System.Net;
using JamaaTech.Smpp.Net.Lib;

namespace JamaaTech.Smpp.Net.Server
{
    public class SmppServerProperties
    {
        public IPAddress IPAddress { get; set; } = IPAddress.Any;

        public int Port { get; set; } = 2775;

        public int BoundPort { get; internal set; }

        public string SystemID { get; set; } = "JamaaSMPP";

        public int MaxConnections { get; set; } = 1000;

        public int BindTimeout { get; set; } = 30000;

        public int IdleTimeout { get; set; }

        public int MaxPduLength { get; set; } = 128 * 1024;

        public int DefaultResponseTimeout { get; set; } = 5000;

        public int Backlog { get; set; } = 100;

        public SmppEncodingService SmppEncodingService { get; set; } = new SmppEncodingService();
    }
}
