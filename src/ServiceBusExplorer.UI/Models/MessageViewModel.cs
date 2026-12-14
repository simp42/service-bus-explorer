using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Runtime.CompilerServices;
using Azure.Messaging.ServiceBus;
using ServiceBusExplorer.Infrastructure;
using ServiceBusExplorer.Infrastructure.Models;

namespace ServiceBusExplorer.UI.Models;

public record MessageProperty(string Key, string Value);

public class MessageViewModel(
    string messageId,
    string label,
    string contentType,
    DateTimeOffset enqueuedTime,
    string body,
    bool isDeadLetter = false,
    IReadOnlyDictionary<string, string>? applicationProperties = null,
    long? sequenceNumber = null,
    string? sessionId = null,
    ServiceBusMessageState? state = null) : INotifyPropertyChanged
{
    private bool _isSelected;

    public string MessageId { get; } = messageId;
    public string Label { get; } = label;
    public string ContentType { get; } = contentType;
    public DateTimeOffset EnqueuedTime { get; } = enqueuedTime;
    public string Body { get; } = body;
    public bool IsDeadLetter { get; } = isDeadLetter;
    public MessageDeleteTarget? DeleteTarget { get; } =
        sequenceNumber.HasValue && state.HasValue
            ? new MessageDeleteTarget(sequenceNumber.Value, messageId, sessionId, state.Value)
            : null;
    /// <summary>Whether this message can be removed without risking a different message.</summary>
    public bool CanDelete => DeleteTarget?.CanDeleteSafely(IsDeadLetter) == true;

    /// <summary>Why <see cref="CanDelete"/> is false, or <c>null</c> when deletion is possible.</summary>
    public string? DeleteUnavailableReason =>
        CanDelete ? null
        : DeleteTarget is null ? "Message identity is unavailable. Reload the message list before deleting."
        : DeleteTarget.State == ServiceBusMessageState.Scheduled
            ? "Scheduled messages cannot be deleted here; they require a cancellation."
            : "Active messages can only be deleted safely when they are deferred.";

    public string Status => IsDeadLetter ? "Dead Letter" : "Active";
    public string StatusColor => IsDeadLetter ? "Red" : "Green";

    public IReadOnlyDictionary<string, string> ApplicationProperties { get; } =
        applicationProperties ?? new Dictionary<string, string>();
    public IReadOnlyList<MessageProperty> Properties =>
        [.. ApplicationProperties.OrderBy(p => p.Key, StringComparer.OrdinalIgnoreCase).Select(p => new MessageProperty(p.Key, p.Value))];
    public bool HasProperties => ApplicationProperties.Count > 0;

    public static MessageViewModel FromMessage(ServiceBusReceivedMessageDto message, string? body = null) =>
        new(message.MessageId, message.Label, message.ContentType, message.EnqueuedTime,
            body ?? message.Body, message.IsDeadLetter, message.ApplicationProperties,
            message.SequenceNumber, message.SessionId, message.State);

    public MessageViewModel WithBody(string body) =>
        new(MessageId, Label, ContentType, EnqueuedTime, body, IsDeadLetter,
            ApplicationProperties, DeleteTarget?.SequenceNumber, DeleteTarget?.SessionId, DeleteTarget?.State);

    // Service Bus stores the dead-letter reason as application properties
    public string? DeadLetterReason => ApplicationProperties.GetValueOrDefault("DeadLetterReason");
    public string? DeadLetterErrorDescription => ApplicationProperties.GetValueOrDefault("DeadLetterErrorDescription");
    public bool HasDeadLetterReason =>
        !string.IsNullOrEmpty(DeadLetterReason) || !string.IsNullOrEmpty(DeadLetterErrorDescription);

    public bool IsSelected
    {
        get => _isSelected;
        set
        {
            if (_isSelected != value)
            {
                _isSelected = value;
                OnPropertyChanged();
            }
        }
    }

    public event PropertyChangedEventHandler? PropertyChanged;

    protected virtual void OnPropertyChanged([CallerMemberName] string? propertyName = null)
    {
        PropertyChanged?.Invoke(this, new PropertyChangedEventArgs(propertyName));
    }
}
