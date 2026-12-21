using System;
using System.Threading;
using System.Threading.Tasks;
using JamaaTech.Smpp.Net.Lib.Protocol;
using Xunit;

namespace JamaaTech.Smpp.Net.Lib.Tests
{
    public class StreamParserLengthTests
    {
        [Theory]
        [InlineData(0u, 0u)]
        [InlineData(15u, 0u)]
        [InlineData(65u, 0u)]
        [InlineData(uint.MaxValue, 0u)]
        [InlineData(0x7FFFFFFFu, 0u)]
        [InlineData(0x80000000u, 0u)]
        [InlineData(0u, 0x0FFFFFFFu)]
        [InlineData(15u, 0x0FFFFFFFu)]
        [InlineData(65u, 0x0FFFFFFFu)]
        [InlineData(uint.MaxValue, 0x0FFFFFFFu)]
        [InlineData(0x7FFFFFFFu, 0x0FFFFFFFu)]
        [InlineData(0x80000000u, 0x0FFFFFFFu)]
        public async Task InvalidLength_StopsBeforeCommandCreationOrAllocation(uint length, uint commandId)
        {
            using (var pair = await NetworkTestHelper.ConnectAsync())
            {
                int requestCount = 0;
                var responseHandler = new ResponseHandlerV2();
                var parser = new StreamParser(
                    pair.Session,
                    responseHandler,
                    request => Interlocked.Increment(ref requestCount),
                    new SmppEncodingService())
                {
                    MaxPduLength = 64
                };
                var fatal = new TaskCompletionSource<PDUException>(TaskCreationOptions.RunContinuationsAsynchronously);
                var pduError = new TaskCompletionSource<PDUErrorEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);
                var parserError = new TaskCompletionSource<ParserExceptionEventArgs>(TaskCreationOptions.RunContinuationsAsynchronously);
                parser.FatalErrorCallback = (exception, header, pdu) =>
                {
                    Assert.Null(pdu);
                    fatal.TrySetResult(exception);
                };
                parser.PDUError += (sender, args) => pduError.TrySetResult(args);
                parser.ParserException += (sender, args) => parserError.TrySetResult(args);
                parser.Start();

                byte[] headerBytes = CreateHeader(length, commandId, 0x11223344);
                int sent = 0;
                while (sent < headerBytes.Length)
                {
                    sent += pair.Peer.Send(headerBytes, sent, headerBytes.Length - sent, System.Net.Sockets.SocketFlags.None);
                }

                PDUException fatalException = await fatal.Task.WaitAsync(TimeSpan.FromSeconds(5));
                PDUErrorEventArgs errorArgs = await pduError.Task.WaitAsync(TimeSpan.FromSeconds(5));
                ParserExceptionEventArgs parserArgs = await parserError.Task.WaitAsync(TimeSpan.FromSeconds(5));

                Assert.Same(fatalException, errorArgs.Exception);
                Assert.Same(fatalException, parserArgs.Exception);
                Assert.Equal(SmppErrorCode.ESME_RINVCMDLEN, fatalException.ErrorCode);
                Assert.Null(errorArgs.Pdu);
                Assert.Equal(headerBytes, errorArgs.ByteDump);
                Assert.Equal(0, requestCount);
                Assert.Equal(0, responseHandler.Count);

                pair.Session.EndSession();
                parser.Stop();
                Assert.False(parser.Running);
            }
        }

        [Fact]
        public async Task FatalCallbackException_DoesNotBypassPublicErrorsOrParserStop()
        {
            using (var pair = await NetworkTestHelper.ConnectAsync())
            {
                var responseHandler = new ResponseHandlerV2();
                var parser = new StreamParser(
                    pair.Session,
                    responseHandler,
                    request => { },
                    new SmppEncodingService())
                {
                    MaxPduLength = 64,
                    FatalErrorCallback = (exception, header, pdu) => throw new InvalidOperationException("callback failed")
                };
                var pduError = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                var parserError = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
                parser.PDUError += (sender, args) => pduError.TrySetResult(true);
                parser.ParserException += (sender, args) => parserError.TrySetResult(true);
                parser.Start();

                byte[] headerBytes = CreateHeader(uint.MaxValue, 0, 1);
                await pair.Peer.SendAsync(headerBytes);

                await Task.WhenAll(pduError.Task, parserError.Task).WaitAsync(TimeSpan.FromSeconds(5));
                pair.Session.EndSession();
                parser.Stop();
                Assert.False(parser.Running);
            }
        }

        private static byte[] CreateHeader(uint length, uint commandId, uint sequenceNumber)
        {
            byte[] bytes = new byte[16];
            WriteUInt32BigEndian(bytes, 0, length);
            WriteUInt32BigEndian(bytes, 4, commandId);
            WriteUInt32BigEndian(bytes, 8, 0);
            WriteUInt32BigEndian(bytes, 12, sequenceNumber);
            return bytes;
        }

        private static void WriteUInt32BigEndian(byte[] buffer, int offset, uint value)
        {
            buffer[offset] = (byte)(value >> 24);
            buffer[offset + 1] = (byte)(value >> 16);
            buffer[offset + 2] = (byte)(value >> 8);
            buffer[offset + 3] = (byte)value;
        }
    }
}
