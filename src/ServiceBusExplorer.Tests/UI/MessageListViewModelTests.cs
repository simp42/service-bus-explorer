using Azure.Messaging.ServiceBus;
using CommunityToolkit.Mvvm.Input;
using FluentAssertions;
using Moq;
using ServiceBusExplorer.Core;
using ServiceBusExplorer.Infrastructure;
using ServiceBusExplorer.Infrastructure.Models;
using ServiceBusExplorer.UI;

namespace ServiceBusExplorer.Tests.UI;

[TestFixture]
public class MessageListViewModelTests
{
    [Test]
    public async Task DeleteWithoutBrokerIdentity_ShouldExplainAndNotCallProviderAsync()
    {
        var (view, delete) = await LoadMessageAsync(includeIdentity: false);

        await ((IAsyncRelayCommand)view.DeleteMessageCommand).ExecuteAsync(null);

        view.ErrorMessage.Should().Contain("identity").And.Contain("Reload");
        delete.VerifyNoOtherCalls();
    }

    [Test]
    public async Task DeleteOrdinaryActiveMessage_ShouldRefuseBeforeConfirmationAndNotCallProviderAsync()
    {
        var (view, delete) = await LoadMessageAsync(includeIdentity: true, ServiceBusMessageState.Active);

        view.SelectedMessage!.CanDelete.Should().BeFalse();
        await ((IAsyncRelayCommand)view.DeleteMessageCommand).ExecuteAsync(null);

        view.ErrorMessage.Should().Contain("deferred");
        delete.VerifyNoOtherCalls();
    }

    [Test]
    public async Task FormatCommand_ShouldKeepTheSelectedBrokerIdentityAsync()
    {
        var (view, _) = await LoadMessageAsync(includeIdentity: true);
        var originalTarget = view.SelectedMessage!.DeleteTarget;

        view.FormatMessageBodyCommand.Execute(null);

        view.SelectedMessage!.Body.Should().Contain("\n");
        view.SelectedMessage.DeleteTarget.Should().Be(originalTarget);
        view.Messages.Single().DeleteTarget.Should().Be(originalTarget);
    }

    private static async Task<(MessageListViewModel View, Mock<IMessageDeleteProvider> Delete)> LoadMessageAsync(
        bool includeIdentity, ServiceBusMessageState state = ServiceBusMessageState.Deferred)
    {
        var auth = Mock.Of<ServiceBusAuthContext>();
        var peek = new Mock<IMessagePeekProvider>(MockBehavior.Strict);
        var delete = new Mock<IMessageDeleteProvider>(MockBehavior.Strict);
        var ns = new Mock<INamespaceProvider>(MockBehavior.Strict);
        ns.Setup(x => x.GetQueuePropertiesAsync("queue", It.IsAny<CancellationToken>()))
            .ReturnsAsync((Azure.Messaging.ServiceBus.Administration.QueueProperties?)null);
        ns.Setup(x => x.DisposeAsync()).Returns(ValueTask.CompletedTask);
        peek.Setup(x => x.DisposeAsync()).Returns(ValueTask.CompletedTask);
        peek.Setup(x => x.GetMessageCountsAsync("queue", null, It.IsAny<CancellationToken>()))
            .ReturnsAsync((1, 0));
        var dto = new ServiceBusReceivedMessageDto(
            "duplicate", "", "application/json", DateTimeOffset.UtcNow, "{\"a\":1}",
            SequenceNumber: includeIdentity ? 844424930131975 : null,
            State: includeIdentity ? state : null);
        peek.Setup(x => x.PeekPagedAsync("queue", null, 1, 50, It.IsAny<CancellationToken>()))
            .ReturnsAsync(new PagedResult<ServiceBusReceivedMessageDto>
            {
                Items = new[] { dto },
                PageNumber = 1,
                PageSize = 50,
                TotalCount = 1
            });
        var service = new MessageService(_ => peek.Object, _ => delete.Object);
        var view = new MessageListViewModel(service, auth,
            (_, _) => throw new InvalidOperationException("No dialog expected"), new LogService(), _ => ns.Object);
        await view.LoadAsync("queue", null);
        view.ErrorMessage.Should().BeNull();
        view.SelectedMessage = view.Messages.Single();
        return (view, delete);
    }
}
