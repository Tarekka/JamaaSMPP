using System.Collections.Generic;
using System.Reflection;
using JamaaTech.Smpp.Net.Client;
using JamaaTech.Smpp.Net.Lib.Protocol;
using Xunit;

namespace JamaaTech.Smpp.Net.Lib.Tests
{
    public class SmppClientTests
    {
        [Fact]
        public void SendMessage_WithEncoding_ReturnsFinalMessageIdAndUsesRequestedEncoding()
        {
            var client = CreateConnectedClient();
            var message = new TextMessage
            {
                Text = new string('a', 134),
                SourceAddress = "source",
                DestinationAddress = "destination",
                SubmitUserMessageReference = false,
                SubmitReceiptedMessageId = false
            };
            int messageSentCount = 0;
            int messagePduSentCount = 0;
            client.MessageSent += (_, __) => messageSentCount++;
            client.MessagePduSent += (_, __) => messagePduSentCount++;

            string messageId = client.SendMessage(message, DataCoding.UCS2);

            Assert.Equal("message-2", messageId);
            Assert.Equal(messageId, message.ReceiptedMessageId);
            Assert.Equal(new[] { DataCoding.UCS2, DataCoding.UCS2 }, client.Encodings);
            Assert.Equal(new[] { 5000, 5000 }, client.Timeouts);
            Assert.Equal(2, messagePduSentCount);
            Assert.Equal(1, messageSentCount);
        }

        private static TestSmppClient CreateConnectedClient()
        {
            var client = new TestSmppClient();
            var session = (SmppClientSession)System.Activator.CreateInstance(
                typeof(SmppClientSession),
                BindingFlags.Instance | BindingFlags.NonPublic,
                null,
                new object[] { new SmppEncodingService() },
                null);
            SetClientField(client, "vTrans", session);
            SetClientField(client, "vState", SmppConnectionState.Connected);
            return client;
        }

        private static void SetClientField(SmppClient client, string name, object value)
        {
            typeof(SmppClient)
                .GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)
                .SetValue(client, value);
        }

        private sealed class TestSmppClient : SmppClient
        {
            public List<DataCoding> Encodings { get; } = new List<DataCoding>();
            public List<int> Timeouts { get; } = new List<int>();

            public override ResponsePDU SendPdu(RequestPDU pdu, int timeout)
            {
                var submitSm = (SubmitSm)pdu;
                Encodings.Add(submitSm.DataCoding);
                Timeouts.Add(timeout);
                var response = (SubmitSmResp)submitSm.CreateDefaultResponce();
                response.MessageID = "message-" + Encodings.Count;
                return response;
            }
        }
    }
}
