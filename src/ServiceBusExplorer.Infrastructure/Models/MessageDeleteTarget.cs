using Azure.Messaging.ServiceBus;

namespace ServiceBusExplorer.Infrastructure.Models;

public sealed record MessageDeleteTarget(
    long SequenceNumber,
    string MessageId,
    string? SessionId,
    ServiceBusMessageState State)
{
    /// <summary>
    ///     Whether the message can be removed without risking a different message.
    ///     Deferred messages are received directly by sequence number. Ordinary
    ///     dead-letter messages are located by a sequence-number scan of the DLQ; abandoning
    ///     the non-matching messages there cannot dead-letter them again. Ordinary active
    ///     messages cannot be scanned safely (abandoning raises their delivery count towards
    ///     MaxDeliveryCount), and scheduled messages need a cancellation instead.
    /// </summary>
    public bool CanDeleteSafely(bool fromDeadLetter) =>
        State == ServiceBusMessageState.Deferred ||
        (fromDeadLetter && State == ServiceBusMessageState.Active);
}
