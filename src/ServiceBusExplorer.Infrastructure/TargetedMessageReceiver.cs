using Azure.Messaging.ServiceBus;
using ServiceBusExplorer.Infrastructure.Models;

namespace ServiceBusExplorer.Infrastructure;

/// <summary>
///     Receives (locks) exactly the message identified by a <see cref="MessageDeleteTarget"/>.
///     Matching is by broker sequence number only: MessageId is sender-assigned and need not
///     be unique, so it is used solely as an additional consistency check.
/// </summary>
internal static class TargetedMessageReceiver
{
    internal const int ScanBatchSize = 100;
    internal const int MaxScanBatches = 10;
    internal static readonly TimeSpan ScanWaitTime = TimeSpan.FromSeconds(2);

    /// <summary>
    ///     Returns the locked target message, or <c>null</c> if it could not be found.
    ///     The receiver must use PeekLock with PrefetchCount 0. Ordinary (non-deferred) messages
    ///     are only located by scanning, which callers must restrict to dead-letter sub-queues.
    /// </summary>
    public static async Task<ServiceBusReceivedMessage?> ReceiveAsync(
        ServiceBusReceiver receiver, MessageDeleteTarget target, CancellationToken cancellationToken)
    {
        var message = target.State == ServiceBusMessageState.Deferred
            ? await receiver.ReceiveDeferredMessageAsync(target.SequenceNumber, cancellationToken)
            : await ScanAsync(receiver, target.SequenceNumber, cancellationToken);

        if (message is null)
        {
            return null;
        }

        if (message.SequenceNumber != target.SequenceNumber || message.MessageId != target.MessageId ||
            message.SessionId != target.SessionId)
        {
            await AbandonQuietlyAsync(receiver, message);
            throw new InvalidOperationException("The received broker identity differs from the selected message; the operation was refused.");
        }

        return message;
    }

    /// <summary>
    ///     Receives batches until the sequence number is found. Non-matching messages stay locked
    ///     while scanning, so later batches return new messages instead of the same head again,
    ///     and are all abandoned before returning, even on failure or cancellation.
    /// </summary>
    private static async Task<ServiceBusReceivedMessage?> ScanAsync(
        ServiceBusReceiver receiver, long sequenceNumber, CancellationToken cancellationToken)
    {
        var held = new List<ServiceBusReceivedMessage>();
        var seen = new HashSet<long>();
        ServiceBusReceivedMessage? found = null;
        try
        {
            for (var batch = 0; batch < MaxScanBatches && found is null; batch++)
            {
                var messages = await receiver.ReceiveMessagesAsync(ScanBatchSize, ScanWaitTime, cancellationToken);
                if (messages.Count == 0)
                {
                    break;
                }

                var wrapped = false;
                foreach (var message in messages)
                {
                    if (found is null && message.SequenceNumber == sequenceNumber)
                    {
                        found = message;
                        continue;
                    }

                    held.Add(message);
                    // A repeat means a held lock expired and redelivered; the scan is no longer progressing.
                    wrapped |= !seen.Add(message.SequenceNumber);
                }

                if (wrapped)
                {
                    break;
                }
            }
        }
        finally
        {
            foreach (var message in held)
            {
                await AbandonQuietlyAsync(receiver, message);
            }
        }

        return found;
    }

    /// <summary>
    ///     Releases a lock without throwing. A failed abandon only means the lock expires on its own.
    /// </summary>
    internal static async Task AbandonQuietlyAsync(ServiceBusReceiver receiver, ServiceBusReceivedMessage message)
    {
        try
        {
            await receiver.AbandonMessageAsync(message, cancellationToken: CancellationToken.None);
        }
        catch (Exception ex) when (ex is ServiceBusException or ObjectDisposedException or InvalidOperationException)
        {
        }
    }
}
