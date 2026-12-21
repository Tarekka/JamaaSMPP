using JamaaTech.Smpp.Net.Lib.Protocol;
using JamaaTech.Smpp.Net.Lib.Util;
using Xunit;

namespace JamaaTech.Smpp.Net.Lib.Tests
{
    public class ServerSidePduTests
    {
        [Fact]
        public void ReplaceSm_DefaultResponse_UsesReplaceSmRespCommand()
        {
            var encodingService = new SmppEncodingService();
            var request = new ReplaceSm(encodingService);

            ResponsePDU response = request.CreateDefaultResponce();

            Assert.IsType<ReplaceSmResp>(response);
            Assert.Equal(CommandType.ReplaceSmResp, response.Header.CommandType);
            Assert.Equal(request.Header.SequenceNumber, response.Header.SequenceNumber);
        }

        [Fact]
        public void DeliverSm_DefaultConstruction_UsesServerCommandSourceAndSessions()
        {
            var deliver = new DeliverSm(new SmppEncodingService());

            Assert.Equal(CommandType.DeliverSm, deliver.Header.CommandType);
            Assert.Equal(SmppEntityType.Any, deliver.AllowedSource);
            Assert.NotEqual(0, (int)deliver.AllowedSource & (int)SmppEntityType.SMSC);
            Assert.NotEqual(0, (int)deliver.AllowedSource & (int)SmppEntityType.ESME);
            Assert.Equal(SmppSessionState.Receiver, deliver.AllowedSession);
            Assert.Equal(0, (int)deliver.AllowedSession & (int)SmppSessionState.Transmitter);
            Assert.NotEqual(0, (int)deliver.AllowedSession & (int)SmppSessionState.Receiver);
            Assert.NotEqual(0, (int)deliver.AllowedSession & (int)SmppSessionState.Transceiver);
        }

        [Fact]
        public void DeliverSm_BytesRoundTrip_ParsesAsDeliverSmWithMessage()
        {
            var encodingService = new SmppEncodingService();
            byte[] message = new byte[] { 1, 2, 3, 4, 5 };
            var deliver = new DeliverSm(encodingService)
            {
                ServiceType = "",
                EsmClass = EsmClass.DeliveryReceipt
            };
            deliver.SourceAddress.Address = "1234";
            deliver.DestinationAddress.Address = "esme1";
            deliver.SetMessageBytes(message);

            byte[] bytes = deliver.GetBytes();
            var buffer = new ByteBuffer(bytes);
            PDUHeader header = PDUHeader.Parse(buffer, encodingService);
            PDU parsed = PDU.CreatePDU(header, encodingService);
            parsed.SetBodyData(buffer);

            var parsedDeliver = Assert.IsType<DeliverSm>(parsed);
            Assert.Equal(CommandType.DeliverSm, parsed.Header.CommandType);
            Assert.Equal(message, parsedDeliver.GetMessageBytes());
            Assert.Equal("1234", parsedDeliver.SourceAddress.Address);
            Assert.Equal("esme1", parsedDeliver.DestinationAddress.Address);
        }

        [Fact]
        public void GenericNack_FromReceivedHeader_AlwaysUsesGenericNackCommandAndPreservesMetadata()
        {
            var encodingService = new SmppEncodingService();
            var received = new PDUHeader(CommandType.SubmitSm, 0x13572468, SmppErrorCode.ESME_RSYSERR);

            var nack = new GenericNack(received, encodingService);

            Assert.Equal(CommandType.GenericNack, nack.Header.CommandType);
            Assert.Equal((uint)0x80000000, (uint)nack.Header.CommandType);
            Assert.Equal(received.SequenceNumber, nack.Header.SequenceNumber);
            Assert.Equal(SmppErrorCode.ESME_RSYSERR, nack.Header.ErrorCode);
            Assert.Equal(16, nack.GetBytes().Length);
            Assert.Equal(16u, nack.Header.CommandLength);
        }

        [Fact]
        public void GenericNack_StaticFactory_PreservesSequenceAndAppliesRequestedError()
        {
            var encodingService = new SmppEncodingService();
            var received = new PDUHeader(CommandType.DataSm, 42, SmppErrorCode.ESME_RINVCMDLEN);

            GenericNack nack = PDU.GenericNack(received, SmppErrorCode.ESME_RSYSERR, encodingService);

            Assert.Equal(CommandType.GenericNack, nack.Header.CommandType);
            Assert.Equal(42u, nack.Header.SequenceNumber);
            Assert.Equal(SmppErrorCode.ESME_RSYSERR, nack.Header.ErrorCode);
            Assert.Equal(16u, nack.Header.CommandLength);
        }
    }
}
