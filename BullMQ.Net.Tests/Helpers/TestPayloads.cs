using BullMQ.Net.Tests.Interfaces;

namespace BullMQ.Net.Tests.Helpers;

public sealed class UserCreated : IUserCreated
{
    public required string UserId { get; init; }
    public required string Email { get; init; }
}
