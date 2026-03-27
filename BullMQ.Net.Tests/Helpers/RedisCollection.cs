using Xunit;

namespace BullMQ.Net.Tests.Helpers;

[CollectionDefinition(Name)]
public sealed class RedisCollection : ICollectionFixture<RedisFixture>
{
    public const string Name = "Redis";
}
