using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Sockets;
using System.Reflection;
using System.Threading.Tasks;
using JamaaTech.Smpp.Net.Lib.Networking;
using Xunit;

namespace JamaaTech.Smpp.Net.Lib.Tests
{
    public class TcpIpSessionSendTests
    {
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task LargeSend_IsCompleteWithSmallPeerReceiveBuffer(bool asynchronous)
        {
            const int length = 4 * 1024 * 1024;
            byte[] expected = new byte[length];
            for (int i = 0; i < length; i++) { expected[i] = (byte)(i * 13 + i / 251); }

            using (var pair = await NetworkTestHelper.ConnectAsync(peerReceiveBufferSize: 1024))
            {
                Task send = asynchronous
                    ? pair.Session.SendAsync(expected)
                    : Task.Run(() => pair.Session.Send(expected));

                byte[] actual = await ReceiveExactlyAsync(pair.Peer, length).WaitAsync(TimeSpan.FromSeconds(20));
                await send.WaitAsync(TimeSpan.FromSeconds(20));

                Assert.Equal(expected, actual);
            }
        }

        [Fact]
        public async Task ConcurrentSenders_DoNotInterleaveFrames()
        {
            const int frameLength = 8192;
            const int frameCount = 24;
            var frames = new List<byte[]>();
            for (int frameIndex = 0; frameIndex < frameCount; frameIndex++)
            {
                byte[] frame = new byte[frameLength];
                BitConverter.GetBytes(frameIndex).CopyTo(frame, 0);
                for (int i = 4; i < frameLength; i++) { frame[i] = (byte)(frameIndex + 1); }
                frames.Add(frame);
            }

            using (var pair = await NetworkTestHelper.ConnectAsync())
            {
                Task[] sends = frames.Select((frame, index) => index % 2 == 0
                    ? Task.Run(() => pair.Session.Send(frame))
                    : pair.Session.SendAsync(frame)).ToArray();

                for (int frameIndex = 0; frameIndex < frameCount; frameIndex++)
                {
                    byte[] frame = await ReceiveExactlyAsync(pair.Peer, frameLength)
                        .WaitAsync(TimeSpan.FromSeconds(20));
                    int expectedIndex = BitConverter.ToInt32(frame, 0);
                    Assert.Equal(frames[expectedIndex], frame);
                    Assert.All(frame.Skip(4), value => Assert.Equal((byte)(expectedIndex + 1), value));
                }
                await Task.WhenAll(sends).WaitAsync(TimeSpan.FromSeconds(20));
            }
        }

        [Fact]
        public async Task SocketDisposal_TranslatesAllSendAndReceiveOverloads()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync())
            {
                var field = typeof(TcpIpSession).GetField("vSocket", BindingFlags.Instance | BindingFlags.NonPublic);
                ((Socket)field.GetValue(pair.Session)).Dispose();
                byte[] buffer = new byte[16];

                Assert.Throws<TcpIpSessionClosedException>(() => pair.Session.Send(buffer));
                Assert.Throws<TcpIpSessionClosedException>(() => pair.Session.Send(buffer, 0, buffer.Length));
                await Assert.ThrowsAsync<TcpIpSessionClosedException>(() => pair.Session.SendAsync(buffer));
                await Assert.ThrowsAsync<TcpIpSessionClosedException>(
                    () => pair.Session.SendAsync(buffer, 0, buffer.Length));
                Assert.Throws<TcpIpSessionClosedException>(() => pair.Session.Receive(buffer));
                Assert.Throws<TcpIpSessionClosedException>(() => pair.Session.Receive(buffer, 0, buffer.Length));
                Assert.False(pair.Session.IsAlive);
            }
        }

        [Fact]
        public async Task EndSession_IsIdempotentAndPublishesClosureOnce()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync())
            {
                int closedCount = 0;
                var closed = new TaskCompletionSource<SessionCloseReason>(TaskCreationOptions.RunContinuationsAsynchronously);
                pair.Session.SessionClosed += (sender, args) =>
                {
                    System.Threading.Interlocked.Increment(ref closedCount);
                    closed.TrySetResult(args.CloseReason);
                };

                pair.Session.EndSession();
                pair.Session.EndSession();
                pair.Peer.Dispose();
                pair.Session.EndSession();

                Assert.Equal(SessionCloseReason.EndSessionCalled,
                    await closed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
                Assert.False(pair.Session.IsAlive);
                Assert.Equal(1, closedCount);
            }
        }

        [Fact]
        public async Task GracefulPeerEOF_RaisesSocketShutdownOnce()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync())
            {
                int closedCount = 0;
                var closed = new TaskCompletionSource<SessionCloseReason>(TaskCreationOptions.RunContinuationsAsynchronously);
                pair.Session.SessionClosed += (sender, args) =>
                {
                    System.Threading.Interlocked.Increment(ref closedCount);
                    closed.TrySetResult(args.CloseReason);
                };
                pair.Peer.Shutdown(SocketShutdown.Both);

                Assert.Equal(0, pair.Session.Receive(new byte[16], 0, 16));
                Assert.Equal(SessionCloseReason.SocketShutdown,
                    await closed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
                pair.Session.EndSession();
                Assert.Equal(1, closedCount);
                Assert.False(pair.Session.IsAlive);
            }
        }

        private static async Task<byte[]> ReceiveExactlyAsync(Socket socket, int length)
        {
            byte[] buffer = new byte[length];
            int received = 0;
            while (received < length)
            {
                int count = await socket.ReceiveAsync(
                    new ArraySegment<byte>(buffer, received, length - received), SocketFlags.None);
                if (count == 0) { throw new SocketException((int)SocketError.ConnectionReset); }
                received += count;
            }
            return buffer;
        }
    }
}
