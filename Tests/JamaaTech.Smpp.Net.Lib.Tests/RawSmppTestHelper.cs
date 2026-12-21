using System;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using JamaaTech.Smpp.Net.Lib.Protocol;
using JamaaTech.Smpp.Net.Lib.Util;
using Xunit;

namespace JamaaTech.Smpp.Net.Lib.Tests
{
    internal static class RawSmppTestHelper
    {
        private static int vSessionId;

        public static SmppServerSession CreateSession(NetworkTestPair pair, int maxPduLength = 128 * 1024)
        {
            IResponseHandler responseHandler = ResponseHandlerFactory.Create(new ResponseHandlerOptions
            {
                Implementation = "concurrent",
                DefaultResponseTimeout = 5000
            });
            return SmppServerSession.Create(
                pair.AcceptedSocket,
                Interlocked.Increment(ref vSessionId),
                new SmppEncodingService(),
                responseHandler,
                maxPduLength,
                5000);
        }

        public static Task SendPduAsync(Socket socket, PDU pdu)
        {
            return socket.SendAsync(pdu.GetBytes(), SocketFlags.None);
        }

        public static async Task<PDU> ReceivePduAsync(Socket socket)
        {
            byte[] headerBytes = await ReceiveExactlyAsync(socket, 16);
            var encodingService = new SmppEncodingService();
            var headerBuffer = new ByteBuffer(headerBytes);
            PDUHeader header = PDUHeader.Parse(headerBuffer, encodingService);
            if (header.CommandLength < 16 || header.CommandLength > 1024 * 1024)
            {
                throw new InvalidOperationException("Invalid PDU length in test: " + header.CommandLength);
            }
            byte[] bodyBytes = await ReceiveExactlyAsync(socket, (int)header.CommandLength - 16);
            byte[] bytes = new byte[header.CommandLength];
            headerBytes.CopyTo(bytes, 0);
            bodyBytes.CopyTo(bytes, 16);
            var buffer = new ByteBuffer(bytes);
            header = PDUHeader.Parse(buffer, encodingService);
            PDU pdu = PDU.CreatePDU(header, encodingService);
            pdu.SetBodyData(buffer);
            return pdu;
        }

        public static async Task<BindResponse> BindAsync(
            Socket socket,
            SmppServerSession session,
            SmppSessionState state,
            string systemId = "esme1")
        {
            SmppEncodingService encodingService = session.SmppEncodingService;
            BindRequest request;
            if (state == SmppSessionState.Receiver) { request = new BindReceiver(encodingService); }
            else if (state == SmppSessionState.Transceiver) { request = new BindTransceiver(encodingService); }
            else { request = new BindTransmitter(encodingService); }
            request.SystemID = systemId;
            request.Password = "secret";
            request.SystemType = "test";
            await SendPduAsync(socket, request);
            return Assert.IsAssignableFrom<BindResponse>(await ReceivePduAsync(socket));
        }

        public static async Task<byte[]> ReceiveExactlyAsync(Socket socket, int length)
        {
            byte[] buffer = new byte[length];
            int received = 0;
            while (received < length)
            {
                int count = await socket.ReceiveAsync(
                    new ArraySegment<byte>(buffer, received, length - received), SocketFlags.None);
                if (count == 0)
                {
                    if (received == 0 && length == 16) { return buffer; }
                    throw new SocketException((int)SocketError.ConnectionReset);
                }
                received += count;
            }
            return buffer;
        }

        public static Task<byte[]> ReceiveHeaderOrEofAsync(Socket socket)
        {
            return ReceiveExactlyAsync(socket, 16);
        }
    }
}
