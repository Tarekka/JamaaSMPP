using System;
using System.Net;
using System.Net.Sockets;
using System.Threading.Tasks;
using JamaaTech.Smpp.Net.Lib.Networking;

namespace JamaaTech.Smpp.Net.Lib.Tests
{
    internal sealed class NetworkTestPair : IDisposable
    {
        public TcpListener Listener { get; set; }
        public Socket Peer { get; set; }
        public TcpIpSession Session { get; set; }

        public void Dispose()
        {
            try { Session?.EndSession(); }
            catch { }
            try { Peer?.Dispose(); }
            catch { }
            try { Listener?.Stop(); }
            catch { }
        }
    }

    internal static class NetworkTestHelper
    {
        public static async Task<NetworkTestPair> ConnectAsync(int peerReceiveBufferSize = 4096)
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            Socket peer = null;
            Socket accepted = null;
            try
            {
                peer = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp)
                {
                    NoDelay = true,
                    ReceiveBufferSize = peerReceiveBufferSize
                };
                Task connect = peer.ConnectAsync(listener.LocalEndpoint);
                accepted = await listener.AcceptSocketAsync().WaitAsync(TimeSpan.FromSeconds(5));
                await connect.WaitAsync(TimeSpan.FromSeconds(5));
                return new NetworkTestPair
                {
                    Listener = listener,
                    Peer = peer,
                    Session = TcpIpSession.OpenServerSession(accepted)
                };
            }
            catch
            {
                try { peer?.Dispose(); }
                catch { }
                try { accepted?.Dispose(); }
                catch { }
                listener.Stop();
                throw;
            }
        }
    }
}
