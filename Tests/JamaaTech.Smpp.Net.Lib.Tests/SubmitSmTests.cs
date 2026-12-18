using JamaaTech.Smpp.Net.Lib.Protocol;
using Xunit;

namespace JamaaTech.Smpp.Net.Lib.Tests
{
    public class SubmitSmTests
    {
        [Fact]
        public void CreateDefaultResponse_UsesSubmitSmRespCommandAndSequenceNumber()
        {
            var request = new SubmitSm(new SmppEncodingService());

            var response = Assert.IsType<SubmitSmResp>(request.CreateDefaultResponce());

            Assert.Equal(CommandType.SubmitSmResp, response.Header.CommandType);
            Assert.Equal(request.Header.SequenceNumber, response.Header.SequenceNumber);
        }
    }
}
