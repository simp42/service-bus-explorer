using Moq;
using ServiceBusExplorer.Core;
using ServiceBusExplorer.Infrastructure;
using ServiceBusExplorer.UI;

namespace ServiceBusExplorer.Tests.UI;

[NonParallelizable]
public class ConnectDialogTests
{
    [Test]
    public async Task FailedConnectionDoesNotExposeSdkException()
    {
        const string key = "test-marker-not-a-credential";
        const string input = "Endpoint=sb://example.invalid/;SharedAccessKeyName=test;SharedAccessKey=" + key;
        var store = new Mock<ISavedConnectionStore>();
        var log = new LogService();
        var dialog = new ConnectDialogViewModel(_ => throw new FormatException(input), store.Object, log)
            { ConnectionString = input, RememberConnection = true, ProfileName = "test" };
        var previous = Console.Out;
        using var output = new StringWriter();
        try
        {
            Console.SetOut(output);
            await dialog.ConnectCommand.ExecuteAsync(null);
        }
        finally
        {
            Console.SetOut(previous);
        }
        Assert.That(dialog.ErrorMessage, Is.Not.Null.And.Not.Contains(key));
        Assert.That(output.ToString(), Does.Not.Contain(key));
        Assert.That(log.GetLogs().Single().Message, Does.Not.Contain(key));
        Assert.That(log.GetLogs().Single().Exception, Is.Null);
        store.Verify(s => s.SaveAsync(It.IsAny<string>(), It.IsAny<string>()), Times.Never);
    }

    [TestCase(true)]
    [TestCase(false)]
    public async Task ValidConnectionIsSavedOnlyWithConsent(bool remember)
    {
        var store = new Mock<ISavedConnectionStore>(MockBehavior.Strict);
        if (remember) store.Setup(s => s.SaveAsync("staging", "test-input")).Returns(Task.CompletedTask);
        var dialog = new ConnectDialogViewModel(_ => Mock.Of<INamespaceProvider>(), store.Object, new LogService())
            { ConnectionString = "test-input", RememberConnection = remember, ProfileName = "staging" };
        bool connected = false;
        dialog.CloseRequested += (_, result) => connected = result.authContext != null;
        await dialog.ConnectCommand.ExecuteAsync(null);
        Assert.That(connected, Is.True);
        store.Verify(s => s.SaveAsync("staging", "test-input"), remember ? Times.Once() : Times.Never());
    }

    [Test]
    public async Task SavedSelectionReadsOnlyOnConnectAndNeverFillsTextbox()
    {
        var store = new Mock<ISavedConnectionStore>(MockBehavior.Strict);
        store.Setup(s => s.ListAsync()).ReturnsAsync(new[] { "staging" });
        var dialog = new ConnectDialogViewModel(_ => Mock.Of<INamespaceProvider>(), store.Object, new LogService())
            { SelectedAuthTabIndex = 2 };
        await dialog.RefreshProfilesCommand.ExecutionTask!;
        Assert.That(dialog.Profiles, Is.EqualTo(new[] { "staging" }));
        dialog.SelectedProfile = "staging";
        store.Verify(s => s.ReadAsync(It.IsAny<string>()), Times.Never);
        store.Setup(s => s.ReadAsync("staging")).ReturnsAsync("test-input");
        bool connected = false;
        dialog.CloseRequested += (_, result) => connected = result.authContext != null;
        await dialog.ConnectCommand.ExecuteAsync(null);
        Assert.That(connected, Is.True);
        Assert.That(dialog.ConnectionString, Is.Null.Or.Empty);
        store.Verify(s => s.ReadAsync("staging"), Times.Once);
    }

    [Test]
    public async Task ForgetRemovesSelectionWithoutReadingTheCredential()
    {
        var store = new Mock<ISavedConnectionStore>(MockBehavior.Strict);
        store.SetupSequence(s => s.ListAsync())
            .ReturnsAsync(new[] { "dev", "staging" }).ReturnsAsync(new[] { "dev" });
        store.Setup(s => s.DeleteAsync("staging")).Returns(Task.CompletedTask);
        var dialog = new ConnectDialogViewModel(_ => Mock.Of<INamespaceProvider>(), store.Object, new LogService())
            { SelectedAuthTabIndex = 2 };
        await dialog.RefreshProfilesCommand.ExecutionTask!;
        dialog.SelectedProfile = "staging";
        await dialog.ForgetProfileCommand.ExecuteAsync(null);
        Assert.That(dialog.ErrorMessage, Is.Null);
        Assert.That(dialog.SelectedProfile, Is.Null);
        Assert.That(dialog.Profiles, Is.EqualTo(new[] { "dev" }));
        store.Verify(s => s.DeleteAsync("staging"), Times.Once);
    }

    [Test]
    public async Task LockedKeyringAllowsExplicitOneTimeRetry()
    {
        var store = new Mock<ISavedConnectionStore>();
        store.Setup(s => s.SaveAsync("staging", "test-secret")).ThrowsAsync(new Exception("test-secret"));
        var dialog = new ConnectDialogViewModel(_ => Mock.Of<INamespaceProvider>(), store.Object, new LogService())
            { ConnectionString = "test-secret", ProfileName = "staging", RememberConnection = true };
        bool connected = false;
        dialog.CloseRequested += (_, result) => connected = result.authContext != null;
        await dialog.ConnectCommand.ExecuteAsync(null);
        Assert.That(connected, Is.False);
        Assert.That(dialog.ErrorMessage, Is.Not.Null.And.Not.Contains("test-secret"));
        dialog.RememberConnection = false;
        await dialog.ConnectCommand.ExecuteAsync(null);
        Assert.That(connected, Is.True);
    }
}
