#nullable disable
using System.ComponentModel;
using Azure.Messaging.ServiceBus;
using FluentAssertions;
using ServiceBusExplorer.Infrastructure;
using ServiceBusExplorer.UI.Models;

namespace ServiceBusExplorer.Tests.UI.Models;

[TestFixture]
public class MessageViewModelTests
{
    [Test]
    public void MappingAndFormatting_ShouldPreserveExactDeleteIdentity()
    {
        var dto = new ServiceBusReceivedMessageDto(
            "duplicate-id", "subject", "application/json", DateTimeOffset.UtcNow, "{\"a\":1}",
            true, SequenceNumber: 844424930131975, SessionId: "session-a",
            State: ServiceBusMessageState.Deferred);

        var message = MessageViewModel.FromMessage(dto).WithBody("{\n  \"a\": 1\n}");

        message.DeleteTarget.Should().NotBeNull();
        message.DeleteTarget!.SequenceNumber.Should().Be(844424930131975);
        message.DeleteTarget.SessionId.Should().Be("session-a");
        message.DeleteTarget.MessageId.Should().Be("duplicate-id");
        message.DeleteTarget.State.Should().Be(ServiceBusMessageState.Deferred);
        message.IsDeadLetter.Should().BeTrue();
        message.Body.Should().Contain("\n");
    }

    [TestCase(false, ServiceBusMessageState.Deferred, true)]
    [TestCase(true, ServiceBusMessageState.Deferred, true)]
    [TestCase(true, ServiceBusMessageState.Active, true)]
    [TestCase(false, ServiceBusMessageState.Active, false)]
    [TestCase(false, ServiceBusMessageState.Scheduled, false)]
    public void CanDelete_ShouldOnlyAllowSafelyTargetableMessages(bool deadLetter, ServiceBusMessageState state, bool expected)
    {
        var dto = new ServiceBusReceivedMessageDto(
            "id", "", "", DateTimeOffset.UtcNow, "body", deadLetter,
            SequenceNumber: 7, State: state);

        var message = MessageViewModel.FromMessage(dto);

        message.CanDelete.Should().Be(expected);
        (message.DeleteUnavailableReason is null).Should().Be(expected);
    }

    [Test]
    public void MappingWithoutBrokerIdentity_ShouldNotAllowDeletion()
    {
        var dto = new ServiceBusReceivedMessageDto(
            "id", "", "", DateTimeOffset.UtcNow, "body");

        MessageViewModel.FromMessage(dto).DeleteTarget.Should().BeNull();
    }

    [Test]
    public void Constructor_ShouldSetPropertiesCorrectly()
    {
        // Arrange
        var messageId = "msg123";
        var label = "test-label";
        var contentType = "application/json";
        var enqueuedTime = DateTimeOffset.Now;
        var body = "test body";
        var isDeadLetter = true;

        // Act
        var sut = new MessageViewModel(messageId, label, contentType, enqueuedTime, body, isDeadLetter);

        // Assert
        sut.MessageId.Should().Be(messageId);
        sut.Label.Should().Be(label);
        sut.ContentType.Should().Be(contentType);
        sut.EnqueuedTime.Should().Be(enqueuedTime);
        sut.Body.Should().Be(body);
        sut.IsDeadLetter.Should().Be(isDeadLetter);
        sut.IsSelected.Should().BeFalse();
    }

    [Test]
    public void Status_ShouldReturnCorrectValue_BasedOnIsDeadLetter()
    {
        // Arrange & Act
        var deadLetterMessage = new MessageViewModel("id", "label", "type", DateTimeOffset.Now, "body", true);
        var activeMessage = new MessageViewModel("id", "label", "type", DateTimeOffset.Now, "body", false);

        // Assert
        deadLetterMessage.Status.Should().Be("Dead Letter");
        activeMessage.Status.Should().Be("Active");
    }

    [Test]
    public void StatusColor_ShouldReturnCorrectValue_BasedOnIsDeadLetter()
    {
        // Arrange & Act
        var deadLetterMessage = new MessageViewModel("id", "label", "type", DateTimeOffset.Now, "body", true);
        var activeMessage = new MessageViewModel("id", "label", "type", DateTimeOffset.Now, "body", false);

        // Assert
        deadLetterMessage.StatusColor.Should().Be("Red");
        activeMessage.StatusColor.Should().Be("Green");
    }

    [Test]
    public void DeadLetterReason_ShouldBeReadFromApplicationProperties()
    {
        // Arrange
        var properties = new Dictionary<string, string>
        {
            ["DeadLetterReason"] = "MaxDeliveryCountExceeded",
            ["DeadLetterErrorDescription"] = "Message could not be consumed after 10 delivery attempts.",
            ["tenant"] = "contoso"
        };

        // Act
        var sut = new MessageViewModel("id", "label", "type", DateTimeOffset.Now, "body", true, properties);

        // Assert
        sut.HasDeadLetterReason.Should().BeTrue();
        sut.DeadLetterReason.Should().Be("MaxDeliveryCountExceeded");
        sut.DeadLetterErrorDescription.Should().Be("Message could not be consumed after 10 delivery attempts.");
        sut.HasProperties.Should().BeTrue();
        sut.Properties.Select(p => p.Key).Should().ContainInOrder("DeadLetterErrorDescription", "DeadLetterReason", "tenant");
    }

    [Test]
    public void Properties_WhenNoneProvided_ShouldBeEmpty()
    {
        // Arrange & Act
        var sut = new MessageViewModel("id", "label", "type", DateTimeOffset.Now, "body", true);

        // Assert
        sut.HasProperties.Should().BeFalse();
        sut.Properties.Should().BeEmpty();
        sut.HasDeadLetterReason.Should().BeFalse();
        sut.DeadLetterReason.Should().BeNull();
    }

    [Test]
    public void IsSelected_WhenChanged_ShouldRaisePropertyChangedEvent()
    {
        // Arrange
        var sut = new MessageViewModel("id", "label", "type", DateTimeOffset.Now, "body", false);
        var eventRaised = false;
        string propertyName = null;
        
        sut.PropertyChanged += (sender, e) =>
        {
            eventRaised = true;
            propertyName = e.PropertyName;
        };

        // Act
        sut.IsSelected = true;

        // Assert
        eventRaised.Should().BeTrue();
        propertyName.Should().Be(nameof(MessageViewModel.IsSelected));
        sut.IsSelected.Should().BeTrue();
    }

    [Test]
    public void IsSelected_WhenSetToSameValue_ShouldNotRaisePropertyChangedEvent()
    {
        // Arrange
        var sut = new MessageViewModel("id", "label", "type", DateTimeOffset.Now, "body", false);
        sut.IsSelected = true; // Set initial value
        
        var eventRaised = false;
        sut.PropertyChanged += (sender, e) => eventRaised = true;

        // Act
        sut.IsSelected = true; // Set same value

        // Assert
        eventRaised.Should().BeFalse();
    }

    [Test]
    public void PropertyChanged_ShouldBeRaisedWithCorrectSenderAndPropertyName()
    {
        // Arrange
        var sut = new MessageViewModel("id", "label", "type", DateTimeOffset.Now, "body", false);
        object eventSender = null;
        PropertyChangedEventArgs eventArgs = null;
        
        sut.PropertyChanged += (sender, e) =>
        {
            eventSender = sender;
            eventArgs = e;
        };

        // Act
        sut.IsSelected = true;

        // Assert
        eventSender.Should().Be(sut);
        eventArgs.Should().NotBeNull();
        eventArgs.PropertyName.Should().Be(nameof(MessageViewModel.IsSelected));
    }
}

