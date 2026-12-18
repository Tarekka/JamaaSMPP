using System.Collections.Generic;
using System.Linq;
using JamaaTech.Smpp.Net.Client;
using JamaaTech.Smpp.Net.Lib.Protocol;
using Xunit;

namespace JamaaTech.Smpp.Net.Lib.Tests
{
    public class TextMessageTests
    {
        private static readonly SmppEncodingService EncodingService = new SmppEncodingService();

        [Theory]
        [InlineData(DataCoding.ASCII, 160, 1)]
        [InlineData(DataCoding.ASCII, 161, 2)]
        [InlineData(DataCoding.ASCII, 306, 2)]
        [InlineData(DataCoding.ASCII, 307, 3)]
        [InlineData(DataCoding.UCS2, 70, 1)]
        [InlineData(DataCoding.UCS2, 71, 2)]
        [InlineData(DataCoding.UCS2, 134, 2)]
        [InlineData(DataCoding.UCS2, 135, 3)]
        public void CalculateSegments_MatchesMessageSplitting(DataCoding encoding, int length, int expected)
        {
            string text = new string('a', length);

            int segments = TextMessage.CalculateSegments(encoding, EncodingService, text);
            int actualPduCount = CreateMessage(text).GetPDUsForTest(encoding).Count();

            Assert.Equal(expected, segments);
            Assert.Equal(expected, actualPduCount);
        }

        private static TestTextMessage CreateMessage(string text)
        {
            return new TestTextMessage
            {
                Text = text,
                SourceAddress = "source",
                DestinationAddress = "destination",
                SubmitUserMessageReference = false,
                SubmitReceiptedMessageId = false
            };
        }

        private sealed class TestTextMessage : TextMessage
        {
            public IEnumerable<SubmitSm> GetPDUsForTest(DataCoding encoding)
            {
                var source = new SmppAddress { Address = SourceAddress };
                var destination = new SmppAddress { Address = DestinationAddress };
                return GetPDUs(encoding, EncodingService, destination, source).Cast<SubmitSm>();
            }
        }
    }
}
