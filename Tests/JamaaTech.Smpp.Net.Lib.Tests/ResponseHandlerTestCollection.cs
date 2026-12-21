using Xunit;

namespace JamaaTech.Smpp.Net.Lib.Tests
{
    [CollectionDefinition(Name, DisableParallelization = true)]
    public sealed class ResponseHandlerTestCollection
    {
        public const string Name = "Response handler timing tests";
    }
}
