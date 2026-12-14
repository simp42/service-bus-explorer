using Azure.Messaging.ServiceBus;
using ServiceBusExplorer.Infrastructure.Models;

namespace ServiceBusExplorer.Infrastructure;

public sealed class AzureMessageResubmitProvider : IMessageResubmitProvider
{
    private readonly ServiceBusClient _client;

    public AzureMessageResubmitProvider(ServiceBusAuthContext authContext)
    {
        ArgumentNullException.ThrowIfNull(authContext);
        _client = authContext.CreateServiceBusClient();
    }

    public async Task<MessageDeleteResult> ResubmitMessageAsync(
        string queueOrTopic,
        string? subscription,
        MessageDeleteTarget target,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(target);
        cancellationToken.ThrowIfCancellationRequested();

        if (!target.CanDeleteSafely(fromDeadLetter: true))
        {
            return new MessageDeleteResult(MessageDeleteOutcome.Unsupported,
                "Only dead-letter messages can be resubmitted. Nothing was sent.");
        }

        var receiverOptions = new ServiceBusReceiverOptions
        {
            SubQueue = SubQueue.DeadLetter,
            ReceiveMode = ServiceBusReceiveMode.PeekLock,
            PrefetchCount = 0
        };

        try
        {
            await using var deadLetterReceiver = string.IsNullOrEmpty(subscription)
                ? _client.CreateReceiver(queueOrTopic, receiverOptions)
                : _client.CreateReceiver(queueOrTopic, subscription, receiverOptions);
            await using var sender = _client.CreateSender(queueOrTopic);

            var original = await TargetedMessageReceiver.ReceiveAsync(deadLetterReceiver, target, cancellationToken);
            if (original is null)
            {
                return new MessageDeleteResult(MessageDeleteOutcome.NotFound,
                    $"{AzureMessageDeleteProvider.NotFoundMessage(target)} Nothing was sent.");
            }

            // This constructor copies the body and all properties from the original message.
            var copy = new Azure.Messaging.ServiceBus.ServiceBusMessage(original);
            copy.ApplicationProperties["OriginalMessageId"] = original.MessageId;
            copy.ApplicationProperties["OriginalSequenceNumber"] = original.SequenceNumber;
            copy.ApplicationProperties["ResubmittedFromDeadLetter"] = true;
            copy.ApplicationProperties["ResubmittedAt"] = DateTimeOffset.UtcNow.ToString("O");
            copy.ApplicationProperties["OriginalDeadLetterReason"] = original.DeadLetterReason ?? "Unknown";
            copy.ApplicationProperties["OriginalDeadLetterErrorDescription"] = original.DeadLetterErrorDescription ?? "Unknown";

            try
            {
                await sender.SendMessageAsync(copy, cancellationToken);
            }
            catch (Exception ex)
            {
                // The send may or may not have reached the broker. Keep the original and
                // release its lock, and never report this as "nothing was sent".
                await TargetedMessageReceiver.AbandonQuietlyAsync(deadLetterReceiver, original);
                if (ex is OperationCanceledException)
                {
                    throw;
                }

                return new MessageDeleteResult(MessageDeleteOutcome.Indeterminate,
                    "Sending the copy was not confirmed; it may have been sent. The dead-letter original was kept. Verify the target entity before retrying.");
            }

            try
            {
                await deadLetterReceiver.CompleteMessageAsync(original, cancellationToken);
            }
            catch (ServiceBusException)
            {
                return new MessageDeleteResult(MessageDeleteOutcome.Indeterminate,
                    "The copy was sent, but removal of the dead-letter original was not acknowledged. Reload and verify before retrying.");
            }

            return new MessageDeleteResult(MessageDeleteOutcome.Deleted,
                "The copy was sent and the dead-letter original was removed.");
        }
        catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessageNotFound)
        {
            return new MessageDeleteResult(MessageDeleteOutcome.NotFound,
                $"{AzureMessageDeleteProvider.NotFoundMessage(target)} Nothing was sent.");
        }
        catch (ServiceBusException ex) when (ex.Reason is
            ServiceBusFailureReason.MessageLockLost or ServiceBusFailureReason.ServiceTimeout or
            ServiceBusFailureReason.ServiceBusy or ServiceBusFailureReason.ServiceCommunicationProblem)
        {
            return new MessageDeleteResult(MessageDeleteOutcome.Unavailable,
                "The selected dead-letter message could not be acquired. Nothing was sent.");
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _client.DisposeAsync();
    }
}
