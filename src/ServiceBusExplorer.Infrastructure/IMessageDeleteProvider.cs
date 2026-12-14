using ServiceBusExplorer.Infrastructure.Models;

namespace ServiceBusExplorer.Infrastructure;

public interface IMessageDeleteProvider : IAsyncDisposable
{
    Task<MessageDeleteResult> DeleteActiveMessageAsync(
        string queueOrTopic,
        string? subscription,
        MessageDeleteTarget target,
        CancellationToken cancellationToken = default);
        
    Task<MessageDeleteResult> DeleteDeadLetterMessageAsync(
        string queueOrTopic,
        string? subscription,
        MessageDeleteTarget target,
        CancellationToken cancellationToken = default);
}
