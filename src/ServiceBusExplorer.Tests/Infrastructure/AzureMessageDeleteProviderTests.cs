using Azure;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using FluentAssertions;
using Moq;
using ServiceBusExplorer.Infrastructure;
using ServiceBusExplorer.Infrastructure.Models;

namespace ServiceBusExplorer.Tests.Infrastructure;

[TestFixture]
public class AzureMessageDeleteProviderTests
{
    private const long Sequence = 844424930131975;
    private Mock<ServiceBusClient> _client = null!;
    private Mock<ServiceBusAdministrationClient> _admin = null!;
    private Mock<ServiceBusReceiver> _receiver = null!;
    private Mock<ServiceBusAuthContext> _auth = null!;
    private AzureMessageDeleteProvider _provider = null!;

    [SetUp]
    public void SetUp()
    {
        _client = new Mock<ServiceBusClient>(MockBehavior.Strict);
        _admin = new Mock<ServiceBusAdministrationClient>(MockBehavior.Strict);
        _receiver = new Mock<ServiceBusReceiver>(MockBehavior.Strict);
        _auth = new Mock<ServiceBusAuthContext>(MockBehavior.Strict);
        _auth.Setup(x => x.CreateServiceBusClient()).Returns(_client.Object);
        _auth.Setup(x => x.CreateAdminClient()).Returns(_admin.Object);
        _client.Setup(x => x.DisposeAsync()).Returns(ValueTask.CompletedTask);
        _receiver.Setup(x => x.DisposeAsync()).Returns(ValueTask.CompletedTask);
        _admin.Setup(x => x.GetQueueAsync("queue", It.IsAny<CancellationToken>()))
            .ReturnsAsync(Response.FromValue(QueueProperties(false), Mock.Of<Response>()));
        _client.Setup(x => x.CreateReceiver("queue", It.Is<ServiceBusReceiverOptions>(
                o => o.ReceiveMode == ServiceBusReceiveMode.PeekLock && o.PrefetchCount == 0 && o.SubQueue == SubQueue.None)))
            .Returns(_receiver.Object);
        _provider = new AzureMessageDeleteProvider(_auth.Object);
    }

    [TearDown]
    public async Task TearDownAsync()
    {
        if (_provider is not null)
        {
            await _provider.DisposeAsync();
        }
    }

    private static QueueProperties QueueProperties(bool requiresSession) =>
        ServiceBusModelFactory.QueueProperties("queue", lockDuration: TimeSpan.FromMinutes(1),
            maxSizeInMegabytes: 1024, requiresSession: requiresSession,
            defaultMessageTimeToLive: TimeSpan.MaxValue, autoDeleteOnIdle: TimeSpan.MaxValue,
            duplicateDetectionHistoryTimeWindow: TimeSpan.FromMinutes(10), maxDeliveryCount: 10,
            maxMessageSizeInKilobytes: 1024, userMetadata: string.Empty);

    private static MessageDeleteTarget Target(
        ServiceBusMessageState state = ServiceBusMessageState.Deferred,
        string? session = null) => new(Sequence, "same-id", session, state);

    private static ServiceBusReceivedMessage Message(
        long sequence = Sequence, string? session = null,
        ServiceBusMessageState state = ServiceBusMessageState.Deferred, string messageId = "same-id") =>
        ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: BinaryData.FromString("body"), messageId: messageId, sequenceNumber: sequence,
            sessionId: session, serviceBusMessageState: state);

    private void SetupDeadLetterReceiver() =>
        _client.Setup(x => x.CreateReceiver("queue", It.Is<ServiceBusReceiverOptions>(
                o => o.ReceiveMode == ServiceBusReceiveMode.PeekLock && o.PrefetchCount == 0 && o.SubQueue == SubQueue.DeadLetter)))
            .Returns(_receiver.Object);

    private void SetupAbandon() =>
        _receiver.Setup(x => x.AbandonMessageAsync(It.IsAny<ServiceBusReceivedMessage>(),
                It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

    private static IReadOnlyList<ServiceBusReceivedMessage> Batch(params ServiceBusReceivedMessage[] messages) => messages;

    [TestCase(false, ServiceBusMessageState.Active)]
    [TestCase(false, ServiceBusMessageState.Scheduled)]
    [TestCase(true, ServiceBusMessageState.Scheduled)]
    public async Task OrdinaryMessage_ShouldRefuseWithoutReceivingOrScanningAsync(bool deadLetter, ServiceBusMessageState state)
    {
        var result = deadLetter
            ? await _provider.DeleteDeadLetterMessageAsync("queue", null, Target(state))
            : await _provider.DeleteActiveMessageAsync("queue", null, Target(state));

        result.Outcome.Should().Be(MessageDeleteOutcome.Unsupported);
        result.Message.Should().NotBeNullOrWhiteSpace();
        _client.VerifyNoOtherCalls();
        _admin.VerifyNoOtherCalls();
        _receiver.VerifyNoOtherCalls();
    }

    [Test]
    public async Task DeferredMessage_ShouldCompleteOnlyTheSelectedFullSequenceAsync()
    {
        var message = Message();
        _receiver.Setup(x => x.ReceiveDeferredMessageAsync(Sequence, It.IsAny<CancellationToken>()))
            .ReturnsAsync(message);
        _receiver.Setup(x => x.CompleteMessageAsync(message, It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);

        var result = await _provider.DeleteActiveMessageAsync("queue", null, Target());

        result.Outcome.Should().Be(MessageDeleteOutcome.Deleted);
        _receiver.Verify(x => x.CompleteMessageAsync(message, It.IsAny<CancellationToken>()), Times.Once);
        _receiver.Verify(x => x.DisposeAsync(), Times.Once);
    }

    [Test]
    public async Task DuplicateIdWithDifferentSequence_ShouldNeverCompleteWrongMessageAsync()
    {
        SetupAbandon();
        var wrong = Message(Sequence + 1);
        _receiver.Setup(x => x.ReceiveDeferredMessageAsync(Sequence, It.IsAny<CancellationToken>()))
            .ReturnsAsync(wrong);

        var act = () => _provider.DeleteActiveMessageAsync("queue", null, Target());

        await act.Should().ThrowAsync<InvalidOperationException>();
        _receiver.Verify(x => x.CompleteMessageAsync(It.IsAny<ServiceBusReceivedMessage>(),
            It.IsAny<CancellationToken>()), Times.Never);
        _receiver.Verify(x => x.AbandonMessageAsync(wrong, It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()), Times.Once);
        _receiver.Verify(x => x.DisposeAsync(), Times.Once);
    }

    [TestCase(ServiceBusFailureReason.MessageNotFound, MessageDeleteOutcome.NotFound)]
    [TestCase(ServiceBusFailureReason.SessionCannotBeLocked, MessageDeleteOutcome.Unavailable)]
    [TestCase(ServiceBusFailureReason.ServiceTimeout, MessageDeleteOutcome.Unavailable)]
    public async Task ReceiveFailure_ShouldNotReportDeletionAsync(
        ServiceBusFailureReason reason, MessageDeleteOutcome expected)
    {
        _receiver.Setup(x => x.ReceiveDeferredMessageAsync(Sequence, It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ServiceBusException("broker failure", reason));

        var result = await _provider.DeleteActiveMessageAsync("queue", null, Target());

        result.Outcome.Should().Be(expected);
        _receiver.Verify(x => x.DisposeAsync(), Times.Once);
    }

    [TestCase(ServiceBusFailureReason.ServiceTimeout)]
    [TestCase(ServiceBusFailureReason.MessageLockLost)]
    [TestCase(ServiceBusFailureReason.SessionLockLost)]
    public async Task CompletionFailure_ShouldReportUncertainOutcomeAsync(ServiceBusFailureReason reason)
    {
        var message = Message();
        _receiver.Setup(x => x.ReceiveDeferredMessageAsync(Sequence, It.IsAny<CancellationToken>()))
            .ReturnsAsync(message);
        _receiver.Setup(x => x.CompleteMessageAsync(message, It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ServiceBusException("credential-bearing detail must not be surfaced", reason));

        var result = await _provider.DeleteActiveMessageAsync("queue", null, Target());

        result.Outcome.Should().Be(MessageDeleteOutcome.Indeterminate);
        result.Message.Should().NotContain("credential-bearing");
        _receiver.Verify(x => x.DisposeAsync(), Times.Once);
    }

    [Test]
    public async Task Cancellation_ShouldPropagateAndDisposeReceiverAsync()
    {
        using var cts = new CancellationTokenSource();
        _receiver.Setup(x => x.ReceiveDeferredMessageAsync(Sequence, cts.Token))
            .ThrowsAsync(new OperationCanceledException(cts.Token));

        var act = () => _provider.DeleteActiveMessageAsync("queue", null, Target(), cts.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        _receiver.Verify(x => x.DisposeAsync(), Times.Once);
    }

    [Test]
    public async Task CancelledRequest_ShouldNotCreateReceiverAsync()
    {
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var act = () => _provider.DeleteActiveMessageAsync("queue", null, Target(), cts.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        _client.VerifyNoOtherCalls();
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task DeferredSession_ShouldAcceptTheExactQueueOrSubscriptionSessionAsync(bool subscription)
    {
        var session = new Mock<ServiceBusSessionReceiver>(MockBehavior.Strict);
        session.Setup(x => x.DisposeAsync()).Returns(ValueTask.CompletedTask);
        var message = Message(session: "session-a");
        session.Setup(x => x.ReceiveDeferredMessageAsync(Sequence, It.IsAny<CancellationToken>())).ReturnsAsync(message);
        session.Setup(x => x.CompleteMessageAsync(message, It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        if (subscription)
        {
            _admin.Setup(x => x.GetSubscriptionAsync("queue", "sub", It.IsAny<CancellationToken>()))
                .ReturnsAsync(Response.FromValue(
                    ServiceBusModelFactory.SubscriptionProperties("queue", "sub",
                        lockDuration: TimeSpan.FromMinutes(1), requiresSession: true,
                        defaultMessageTimeToLive: TimeSpan.MaxValue, autoDeleteOnIdle: TimeSpan.MaxValue,
                        maxDeliveryCount: 10, userMetadata: string.Empty),
                    Mock.Of<Response>()));
            _client.Setup(x => x.AcceptSessionAsync("queue", "sub", "session-a",
                    It.Is<ServiceBusSessionReceiverOptions>(o => o.PrefetchCount == 0 && o.ReceiveMode == ServiceBusReceiveMode.PeekLock),
                    It.IsAny<CancellationToken>()))
                .ReturnsAsync(session.Object);
        }
        else
        {
            _admin.Setup(x => x.GetQueueAsync("queue", It.IsAny<CancellationToken>()))
                .ReturnsAsync(Response.FromValue(QueueProperties(true), Mock.Of<Response>()));
            _client.Setup(x => x.AcceptSessionAsync("queue", "session-a",
                    It.Is<ServiceBusSessionReceiverOptions>(o => o.PrefetchCount == 0 && o.ReceiveMode == ServiceBusReceiveMode.PeekLock),
                    It.IsAny<CancellationToken>()))
                .ReturnsAsync(session.Object);
        }

        var result = await _provider.DeleteActiveMessageAsync("queue", subscription ? "sub" : null, Target(session: "session-a"));

        result.Outcome.Should().Be(MessageDeleteOutcome.Deleted);
        session.Verify(x => x.CompleteMessageAsync(message, It.IsAny<CancellationToken>()), Times.Once);
        session.Verify(x => x.DisposeAsync(), Times.Once);
        _receiver.VerifyNoOtherCalls();
    }

    [Test]
    public async Task SessionContention_ShouldReturnUnavailableWithoutNormalReceiveFallbackAsync()
    {
        _admin.Setup(x => x.GetQueueAsync("queue", It.IsAny<CancellationToken>()))
            .ReturnsAsync(Response.FromValue(QueueProperties(true), Mock.Of<Response>()));
        _client.Setup(x => x.AcceptSessionAsync("queue", "session-a",
                It.IsAny<ServiceBusSessionReceiverOptions>(), It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ServiceBusException("busy", ServiceBusFailureReason.SessionCannotBeLocked));

        var result = await _provider.DeleteActiveMessageAsync("queue", null, Target(session: "session-a"));

        result.Outcome.Should().Be(MessageDeleteOutcome.Unavailable);
        _receiver.VerifyNoOtherCalls();
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task DeferredDeadLetter_ShouldUseSubqueueReceiverWithoutAcceptingParentSessionAsync(bool subscription)
    {
        var message = Message(session: "session-a");
        _receiver.Setup(x => x.ReceiveDeferredMessageAsync(Sequence, It.IsAny<CancellationToken>())).ReturnsAsync(message);
        _receiver.Setup(x => x.CompleteMessageAsync(message, It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);
        if (subscription)
        {
            _client.Setup(x => x.CreateReceiver("queue", "sub", It.Is<ServiceBusReceiverOptions>(o => o.SubQueue == SubQueue.DeadLetter && o.PrefetchCount == 0)))
                .Returns(_receiver.Object);
        }
        else
        {
            _client.Setup(x => x.CreateReceiver("queue", It.Is<ServiceBusReceiverOptions>(o => o.SubQueue == SubQueue.DeadLetter && o.PrefetchCount == 0)))
                .Returns(_receiver.Object);
        }

        var result = await _provider.DeleteDeadLetterMessageAsync("queue", subscription ? "sub" : null, Target(session: "session-a"));

        result.Outcome.Should().Be(MessageDeleteOutcome.Deleted);
        _admin.VerifyNoOtherCalls();
        _receiver.Verify(x => x.DisposeAsync(), Times.Once);
    }

    [Test]
    public async Task DeadLetterScan_ShouldCompleteOnlyTheSelectedSequenceAmongDuplicateIdsAsync()
    {
        SetupDeadLetterReceiver();
        SetupAbandon();
        var before = Message(Sequence - 1, state: ServiceBusMessageState.Active);
        var target = Message(Sequence, state: ServiceBusMessageState.Active);
        var after = Message(Sequence + 1, state: ServiceBusMessageState.Active);
        _receiver.Setup(x => x.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(Batch(before, target, after));
        _receiver.Setup(x => x.CompleteMessageAsync(target, It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);

        var result = await _provider.DeleteDeadLetterMessageAsync("queue", null, Target(ServiceBusMessageState.Active));

        result.Outcome.Should().Be(MessageDeleteOutcome.Deleted);
        _receiver.Verify(x => x.CompleteMessageAsync(target, It.IsAny<CancellationToken>()), Times.Once);
        _receiver.Verify(x => x.CompleteMessageAsync(It.Is<ServiceBusReceivedMessage>(m => m != target), It.IsAny<CancellationToken>()), Times.Never);
        _receiver.Verify(x => x.AbandonMessageAsync(before, It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()), Times.Once);
        _receiver.Verify(x => x.AbandonMessageAsync(after, It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()), Times.Once);
        _receiver.Verify(x => x.AbandonMessageAsync(target, It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()), Times.Never);
        _admin.VerifyNoOtherCalls();
    }

    [Test]
    public async Task DeadLetterScan_ShouldKeepEarlierLocksUntilFoundSoLaterBatchesProgressAsync()
    {
        SetupDeadLetterReceiver();
        SetupAbandon();
        var first = Message(1, state: ServiceBusMessageState.Active);
        var target = Message(Sequence, state: ServiceBusMessageState.Active);
        _receiver.SetupSequence(x => x.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(Batch(first))
            .ReturnsAsync(Batch(target));
        _receiver.Setup(x => x.CompleteMessageAsync(target, It.IsAny<CancellationToken>())).Returns(Task.CompletedTask);

        var result = await _provider.DeleteDeadLetterMessageAsync("queue", null, Target(ServiceBusMessageState.Active));

        result.Outcome.Should().Be(MessageDeleteOutcome.Deleted);
        _receiver.Verify(x => x.AbandonMessageAsync(first, It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Test]
    public async Task DeadLetterScan_NotFound_ShouldReleaseEverythingAndCompleteNothingAsync()
    {
        SetupDeadLetterReceiver();
        SetupAbandon();
        var other = Message(1, state: ServiceBusMessageState.Active);
        _receiver.SetupSequence(x => x.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(Batch(other))
            .ReturnsAsync(Batch());

        var result = await _provider.DeleteDeadLetterMessageAsync("queue", null, Target(ServiceBusMessageState.Active));

        result.Outcome.Should().Be(MessageDeleteOutcome.NotFound);
        _receiver.Verify(x => x.CompleteMessageAsync(It.IsAny<ServiceBusReceivedMessage>(), It.IsAny<CancellationToken>()), Times.Never);
        _receiver.Verify(x => x.AbandonMessageAsync(other, It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()), Times.Once);
    }

    [Test]
    public async Task DeadLetterScan_RedeliveredMessage_ShouldStopScanningAsync()
    {
        SetupDeadLetterReceiver();
        SetupAbandon();
        var other = Message(1, state: ServiceBusMessageState.Active);
        _receiver.Setup(x => x.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(Batch(other));

        var result = await _provider.DeleteDeadLetterMessageAsync("queue", null, Target(ServiceBusMessageState.Active));

        result.Outcome.Should().Be(MessageDeleteOutcome.NotFound);
        _receiver.Verify(x => x.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()), Times.Exactly(2));
    }

    [Test]
    public async Task DeadLetterScan_FailureMidScan_ShouldReleaseHeldLocksAsync()
    {
        SetupDeadLetterReceiver();
        SetupAbandon();
        var other = Message(1, state: ServiceBusMessageState.Active);
        _receiver.SetupSequence(x => x.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(Batch(other))
            .ThrowsAsync(new ServiceBusException("busy", ServiceBusFailureReason.ServiceTimeout));

        var result = await _provider.DeleteDeadLetterMessageAsync("queue", null, Target(ServiceBusMessageState.Active));

        result.Outcome.Should().Be(MessageDeleteOutcome.Unavailable);
        _receiver.Verify(x => x.AbandonMessageAsync(other, It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()), Times.Once);
        _receiver.Verify(x => x.CompleteMessageAsync(It.IsAny<ServiceBusReceivedMessage>(), It.IsAny<CancellationToken>()), Times.Never);
    }

    [Test]
    public async Task DeadLetterScan_SequenceMatchWithDifferentMessageId_ShouldRefuseAndReleaseAsync()
    {
        SetupDeadLetterReceiver();
        SetupAbandon();
        var mismatch = Message(Sequence, state: ServiceBusMessageState.Active, messageId: "other-id");
        _receiver.Setup(x => x.ReceiveMessagesAsync(It.IsAny<int>(), It.IsAny<TimeSpan?>(), It.IsAny<CancellationToken>()))
            .ReturnsAsync(Batch(mismatch));

        var act = () => _provider.DeleteDeadLetterMessageAsync("queue", null, Target(ServiceBusMessageState.Active));

        await act.Should().ThrowAsync<InvalidOperationException>();
        _receiver.Verify(x => x.CompleteMessageAsync(It.IsAny<ServiceBusReceivedMessage>(), It.IsAny<CancellationToken>()), Times.Never);
        _receiver.Verify(x => x.AbandonMessageAsync(mismatch, It.IsAny<IDictionary<string, object>>(), It.IsAny<CancellationToken>()), Times.Once);
    }
}
