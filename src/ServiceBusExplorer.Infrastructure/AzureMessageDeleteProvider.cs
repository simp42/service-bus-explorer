using Azure.Messaging.ServiceBus;
using ServiceBusExplorer.Infrastructure.Models;

namespace ServiceBusExplorer.Infrastructure;

public sealed class AzureMessageDeleteProvider : IMessageDeleteProvider
{
    private readonly ServiceBusClient _client;
    private readonly ServiceBusAuthContext _authContext;

    public AzureMessageDeleteProvider(ServiceBusAuthContext authContext)
    {
        ArgumentNullException.ThrowIfNull(authContext);
        _authContext = authContext;
        _client = authContext.CreateServiceBusClient();
    }

    public Task<MessageDeleteResult> DeleteActiveMessageAsync(
        string queueOrTopic, string? subscription, MessageDeleteTarget target,
        CancellationToken cancellationToken = default) =>
        DeleteAsync(queueOrTopic, subscription, target, SubQueue.None, cancellationToken);

    public Task<MessageDeleteResult> DeleteDeadLetterMessageAsync(
        string queueOrTopic, string? subscription, MessageDeleteTarget target,
        CancellationToken cancellationToken = default) =>
        DeleteAsync(queueOrTopic, subscription, target, SubQueue.DeadLetter, cancellationToken);

    private async Task<MessageDeleteResult> DeleteAsync(
        string queueOrTopic, string? subscription, MessageDeleteTarget target,
        SubQueue subQueue, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(target);
        cancellationToken.ThrowIfCancellationRequested();

        // Peek is a disconnected snapshot, not a lock. Only deferred messages can be received
        // by sequence number. Dead-letter messages are found by a sequence-number scan whose
        // abandoned non-matches cannot be dead-lettered again; scanning the active entity would
        // raise unrelated messages' delivery counts and could dead-letter them.
        if (!target.CanDeleteSafely(subQueue == SubQueue.DeadLetter))
        {
            return new MessageDeleteResult(MessageDeleteOutcome.Unsupported,
                target.State == ServiceBusMessageState.Scheduled
                    ? "Scheduled messages require a separate cancellation operation and cannot be deleted here."
                    : "Active messages can only be deleted safely when they are deferred. Receiving ordinary active messages to find this one would affect unrelated messages.");
        }

        try
        {
            await using var receiver = await CreateReceiverAsync(queueOrTopic, subscription, target, subQueue, cancellationToken);
            var message = await TargetedMessageReceiver.ReceiveAsync(receiver, target, cancellationToken);
            if (message is null)
            {
                return NotFound(target);
            }

            try
            {
                await receiver.CompleteMessageAsync(message, cancellationToken);
            }
            catch (ServiceBusException)
            {
                // A failed/lost acknowledgement cannot prove whether the broker removed the
                // message. Do not retry completion or report either definitive failure or success.
                return new MessageDeleteResult(MessageDeleteOutcome.Indeterminate,
                    "Deletion acknowledgement was not received. The message may have been deleted. Reload and verify before retrying.");
            }

            return new MessageDeleteResult(MessageDeleteOutcome.Deleted, "Message completion was acknowledged by Service Bus.");
        }
        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessageNotFound)
        {
            return NotFound(target);
        }
        catch (ServiceBusException ex) when (ex.Reason is
            ServiceBusFailureReason.SessionCannotBeLocked or ServiceBusFailureReason.SessionLockLost or
            ServiceBusFailureReason.MessageLockLost or ServiceBusFailureReason.ServiceTimeout or
            ServiceBusFailureReason.ServiceBusy or ServiceBusFailureReason.ServiceCommunicationProblem)
        {
            return new MessageDeleteResult(MessageDeleteOutcome.Unavailable,
                "The selected message or session could not be acquired. Another receiver may hold its lock, or Service Bus may be temporarily unavailable.");
        }
    }

    private async Task<ServiceBusReceiver> CreateReceiverAsync(
        string queueOrTopic, string? subscription, MessageDeleteTarget target,
        SubQueue subQueue, CancellationToken cancellationToken)
    {
        // DLQs do not use the parent entity's session lock. For main entities, consult
        // RequiresSession: a SessionId property alone does not mean sessions are enabled.
        if (subQueue == SubQueue.None)
        {
            var admin = _authContext.CreateAdminClient();
            var requiresSession = string.IsNullOrEmpty(subscription)
                ? (await admin.GetQueueAsync(queueOrTopic, cancellationToken)).Value.RequiresSession
                : (await admin.GetSubscriptionAsync(queueOrTopic, subscription, cancellationToken)).Value.RequiresSession;
            if (requiresSession)
            {
                if (string.IsNullOrEmpty(target.SessionId))
                {
                    throw new InvalidOperationException("A session-enabled entity requires the selected message's session ID. Reload before retrying.");
                }

                var options = new ServiceBusSessionReceiverOptions
                {
                    ReceiveMode = ServiceBusReceiveMode.PeekLock,
                    PrefetchCount = 0
                };
                return string.IsNullOrEmpty(subscription)
                    ? await _client.AcceptSessionAsync(queueOrTopic, target.SessionId, options, cancellationToken)
                    : await _client.AcceptSessionAsync(queueOrTopic, subscription, target.SessionId, options, cancellationToken);
            }
        }

        var receiverOptions = new ServiceBusReceiverOptions
        {
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
            PrefetchCount = 0,
            SubQueue = subQueue
        };
        return string.IsNullOrEmpty(subscription)
            ? _client.CreateReceiver(queueOrTopic, receiverOptions)
            : _client.CreateReceiver(queueOrTopic, subscription, receiverOptions);
    }

    private static MessageDeleteResult NotFound(MessageDeleteTarget target) =>
        new(MessageDeleteOutcome.NotFound, NotFoundMessage(target));

    internal static string NotFoundMessage(MessageDeleteTarget target) =>
        target.State == ServiceBusMessageState.Deferred
            ? "The selected sequence could not be retrieved as a deferred message. It may have been processed or its state may have changed. Reload before retrying."
            : $"The selected message was not found among the first {TargetedMessageReceiver.ScanBatchSize * TargetedMessageReceiver.MaxScanBatches} available dead-letter messages. It may have been processed, or it may be locked or further back in the queue. Reload before retrying.";

    public async ValueTask DisposeAsync() => await _client.DisposeAsync();
}
