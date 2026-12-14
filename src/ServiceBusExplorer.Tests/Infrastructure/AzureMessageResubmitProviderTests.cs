using Azure.Messaging.ServiceBus;
using FluentAssertions;
using Moq;
using ServiceBusExplorer.Infrastructure;
using ServiceBusExplorer.Infrastructure.Models;

namespace ServiceBusExplorer.Tests.Infrastructure;

[TestFixture]
public class AzureMessageResubmitProviderTests
{
    private const long Sequence = 844424930131975;
    private Mock<ServiceBusClient> _client = null!;
    private Mock<ServiceBusReceiver> _receiver = null!;
    private Mock<ServiceBusSender> _sender = null!;
    private Mock<ServiceBusAuthContext> _auth = null!;
    private AzureMessageResubmitProvider _provider = null!;
    private readonly List<Azure.Messaging.ServiceBus.ServiceBusMessage> _sent = [];

    [SetUp]
    public void SetUp()
    {
        _sent.Clear();
        _client = new Mock<ServiceBusClient>(MockBehavior.Strict);
        _receiver = new Mock<ServiceBusReceiver>(MockBehavior.Strict);
        _sender = new Mock<ServiceBusSender>(MockBehavior.Strict);
        _auth = new Mock<ServiceBusAuthContext>(MockBehavior.Strict);
        _auth.Setup(x => x.CreateServiceBusClient()).Returns(_client.Object);
        _client.Setup(x => x.DisposeAsync()).Returns(ValueTask.CompletedTask);
        _receiver.Setup(x => x.DisposeAsync()).Returns(ValueTask.CompletedTask);
        _sender.Setup(x => x.DisposeAsync()).Returns(ValueTask.CompletedTask);
        _client.Setup(x => x.CreateReceiver("queue", It.Is<ServiceBusReceiverOptions>(
                o => o.SubQueue == SubQueue.DeadLetter && o.PrefetchCount == 0 && o.ReceiveMode == ServiceBusReceiveMode.PeekLock)))
            .Returns(_receiver.Object);
        _client.Setup(x => x.CreateSender("queue")).Returns(_sender.Object);
        _receiver.Setup(x => x.AbandonMessageAsync(It.IsAny<ServiceBusReceivedMessage>(),
                It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        _provider = new AzureMessageResubmitProvider(_auth.Object);
    }

    [TearDown]
    public async Task TearDownAsync() => await _provider.DisposeAsync();

    private static MessageDeleteTarget Target(ServiceBusMessageState state = ServiceBusMessageState.Active) =>
        new(Sequence, "same-id", null, state);

    private static ServiceBusReceivedMessage Message(long sequence, string body = "body") =>
        ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: BinaryData.FromString(body), messageId: "same-id", sequenceNumber: sequence,
            serviceBusMessageState: ServiceBusMessageState.Active);

    private void SetupSend() =>
        _sender.Setup(x => x.SendMessageAsync(It.IsAny<Azure.Messaging.ServiceBus.ServiceBusMessage>(), It.IsAny<CancellationToken>()))
            .Callback<Azure.Messaging.ServiceBus.ServiceBusMessage, CancellationToken>((m, _) => _sent.Add(m))
            .Returns(Task.CompletedTask);

    private void SetupBatch(params ServiceBusReceivedMessage[] messages) =>
        _receiver.SetupSequence(x => x.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(messages)
            .ReturnsAsync([]);

    [Test]
    public async Task DuplicateIds_ShouldResubmitAndRemoveOnlyTheSelectedSequenceAsync()
    {
        var other = Message(Sequence - 1, "wrong");
        var target = Message(Sequence, "right");
        SetupBatch(other, target);
        SetupSend();
        _receiver.Setup(x => x.CompleteMessageAsync(target, It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);

        var result = await _provider.ResubmitMessageAsync("queue", null, Target());

        result.Outcome.Should().Be(MessageDeleteOutcome.Deleted);
        _sent.Should().ContainSingle();
        _sent[0].Body.ToString().Should().Be("right");
        _sent[0].ApplicationProperties["OriginalSequenceNumber"].Should().Be(Sequence);
        _receiver.Verify(x => x.CompleteMessageAsync(It.Is<ServiceBusReceivedMessage>(m => m != target), It.IsAny<CancellationToken>()), Times.Never);
        _receiver.Verify(x => x.AbandonMessageAsync(other, It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Test]
    public async Task NotFound_ShouldSendNothingAsync()
    {
        SetupBatch(Message(1));

        var result = await _provider.ResubmitMessageAsync("queue", null, Target());

        result.Outcome.Should().Be(MessageDeleteOutcome.NotFound);
        result.Message.Should().Contain("Nothing was sent");
        _sender.Verify(x => x.SendMessageAsync(It.IsAny<Azure.Messaging.ServiceBus.ServiceBusMessage>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Test]
    public async Task SendFailure_ShouldKeepOriginalAndReportUncertainSendAsync()
    {
        var target = Message(Sequence);
        SetupBatch(target);
        _sender.Setup(x => x.SendMessageAsync(It.IsAny<Azure.Messaging.ServiceBus.ServiceBusMessage>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ServiceBusException("timeout", ServiceBusFailureReason.ServiceTimeout));

        var result = await _provider.ResubmitMessageAsync("queue", null, Target());

        result.Outcome.Should().Be(MessageDeleteOutcome.Indeterminate);
        result.Message.Should().NotContain("Nothing was sent");
        _receiver.Verify(x => x.CompleteMessageAsync(It.IsAny<ServiceBusReceivedMessage>(), It.IsAny<CancellationToken>()), Times.Never);
        _receiver.Verify(x => x.AbandonMessageAsync(target, It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Test]
    public async Task CompletionFailure_ShouldReportUncertainRemovalAsync()
    {
        var target = Message(Sequence);
        SetupBatch(target);
        SetupSend();
        _receiver.Setup(x => x.CompleteMessageAsync(target, It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ServiceBusException("lost", ServiceBusFailureReason.MessageLockLost));

        var result = await _provider.ResubmitMessageAsync("queue", null, Target());

        result.Outcome.Should().Be(MessageDeleteOutcome.Indeterminate);
        _sent.Should().ContainSingle();
    }

    [Test]
    public async Task ScheduledTarget_ShouldBeRefusedWithoutTouchingTheBrokerAsync()
    {
        var result = await _provider.ResubmitMessageAsync("queue", null, Target(ServiceBusMessageState.Scheduled));

        result.Outcome.Should().Be(MessageDeleteOutcome.Unsupported);
        _client.Verify(x => x.CreateReceiver(It.IsAny<string>(), It.IsAny<ServiceBusReceiverOptions>()), Times.Never);
        _client.Verify(x => x.CreateSender(It.IsAny<string>()), Times.Never);
    }
}
