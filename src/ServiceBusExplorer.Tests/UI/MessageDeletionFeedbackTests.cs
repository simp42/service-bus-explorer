using FluentAssertions;
using ServiceBusExplorer.Infrastructure.Models;
using ServiceBusExplorer.UI;

namespace ServiceBusExplorer.Tests.UI;

[TestFixture]
public class MessageDeletionFeedbackTests
{
    [TestCase(MessageDeleteOutcome.Unsupported)]
    [TestCase(MessageDeleteOutcome.Unavailable)]
    [TestCase(MessageDeleteOutcome.NotFound)]
    [TestCase(MessageDeleteOutcome.Indeterminate)]
    public void SentReplacementWithUnconfirmedDeletion_ShouldWarnAgainstResending(MessageDeleteOutcome outcome)
    {
        var warning = MessageListViewModel.ReplacementDeletionWarning(new MessageDeleteResult(outcome, "Broker detail."));

        warning.Should().Contain("Replacement sent");
        warning.Should().Contain("original deletion was not confirmed");
        warning.Should().Contain("Do not resend");
        warning.Should().Contain("Broker detail.");
    }

    [Test]
    public void SentReplacementWithAcknowledgedDeletion_ShouldNotShowPartialSuccessWarning()
    {
        MessageListViewModel.ReplacementDeletionWarning(
            new MessageDeleteResult(MessageDeleteOutcome.Deleted, "Completed.")).Should().BeNull();
    }
}
