using Azure;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using FluentAssertions;
using Moq;
using ServiceBusExplorer.Infrastructure;
using ServiceBusExplorer.Infrastructure.Models;
using ServiceBusExplorer.UI.Models;

namespace ServiceBusExplorer.Tests.Infrastructure;

[TestFixture]
public class AzureMessagePeekProviderTests
{
    [TestCase(false, false)]
    [TestCase(false, true)]
    [TestCase(true, false)]
    [TestCase(true, true)]
    public async Task Browsing_ShouldPreserveBrokerIdentityThroughUiFormattingAsync(bool deadLetter, bool paged)
    {
        var client = new Mock<ServiceBusClient>(MockBehavior.Strict);
        var admin = new Mock<ServiceBusAdministrationClient>(MockBehavior.Strict);
        var receiver = new Mock<ServiceBusReceiver>(MockBehavior.Strict);
        var auth = new Mock<ServiceBusAuthContext>(MockBehavior.Strict);
        auth.Setup(x => x.CreateServiceBusClient()).Returns(client.Object);
        auth.Setup(x => x.CreateAdminClient()).Returns(admin.Object);
        client.Setup(x => x.CreateReceiver("queue", It.Is<ServiceBusReceiverOptions>(
                o => o.SubQueue == (deadLetter ? SubQueue.DeadLetter : SubQueue.None))))
            .Returns(receiver.Object);
        client.Setup(x => x.DisposeAsync()).Returns(ValueTask.CompletedTask);
        receiver.Setup(x => x.DisposeAsync()).Returns(ValueTask.CompletedTask);
        admin.Setup(x => x.GetQueueRuntimePropertiesAsync("queue", It.IsAny<CancellationToken>()))
            .ReturnsAsync(Response.FromValue(ServiceBusModelFactory.QueueRuntimeProperties(
                "queue", activeMessageCount: 1, deadLetterMessageCount: 1, totalMessageCount: 2), Mock.Of<Response>()));
        var brokerMessage = ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: BinaryData.FromString("{\"a\":1}"), messageId: "duplicate-id", sequenceNumber: 844424930131975,
            sessionId: "session-a", partitionKey: "session-a", deliveryCount: 4,
            serviceBusMessageState: ServiceBusMessageState.Deferred);
        receiver.Setup(x => x.PeekMessagesAsync(1, null, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new[] { brokerMessage });
        await using var provider = new AzureMessagePeekProvider(auth.Object);

        IReadOnlyList<ServiceBusReceivedMessageDto> messages = paged
            ? (deadLetter
                ? await provider.PeekDeadLetterPagedAsync("queue", null, 1, 1)
                : await provider.PeekPagedAsync("queue", null, 1, 1)).Items
            : deadLetter
                ? await provider.PeekDeadLetterAsync("queue", null, 1)
                : await provider.PeekAsync("queue", null, 1);
        var dto = messages.Single();
        var view = MessageViewModel.FromMessage(dto).WithBody("{\n  \"a\": 1\n}");

        view.DeleteTarget.Should().Be(new MessageDeleteTarget(
            844424930131975, "duplicate-id", "session-a", ServiceBusMessageState.Deferred));
        view.IsDeadLetter.Should().Be(deadLetter);
        dto.PartitionKey.Should().Be("session-a");
        dto.DeliveryCount.Should().Be(4);
        receiver.Verify(x => x.DisposeAsync(), Times.Once);
    }
}
