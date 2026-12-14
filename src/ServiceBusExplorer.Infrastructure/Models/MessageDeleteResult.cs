namespace ServiceBusExplorer.Infrastructure.Models;

public enum MessageDeleteOutcome
{
    Deleted,
    NotFound,
    Unavailable,
    Unsupported,
    Indeterminate
}

public sealed record MessageDeleteResult(MessageDeleteOutcome Outcome, string Message);
