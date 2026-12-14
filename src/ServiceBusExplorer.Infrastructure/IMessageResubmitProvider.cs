using ServiceBusExplorer.Infrastructure.Models;

namespace ServiceBusExplorer.Infrastructure;

public interface IMessageResubmitProvider : IAsyncDisposable
{
    /// <summary>
    /// Resubmits the dead-letter message identified by <paramref name="target"/> back to the
    /// entity and removes the original. The result describes the original's removal:
    /// <see cref="MessageDeleteOutcome.Deleted"/> means the copy was sent and the original removed;
    /// <see cref="MessageDeleteOutcome.Indeterminate"/> means the copy was sent but removal is unconfirmed;
    /// any other outcome means nothing was sent.
    /// </summary>
    Task<MessageDeleteResult> ResubmitMessageAsync(
        string queueOrTopic,
        string? subscription,
        MessageDeleteTarget target,
        CancellationToken cancellationToken = default);
}
