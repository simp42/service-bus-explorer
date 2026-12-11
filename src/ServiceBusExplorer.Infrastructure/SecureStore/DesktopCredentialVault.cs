using System.Text;
using SecureStore;

namespace ServiceBusExplorer.Infrastructure;

internal sealed class DesktopCredentialVault : INativeKeyring
{
    internal static readonly DesktopCredentialVault Instance = new();
    private readonly ICredentialStore store;

    private DesktopCredentialVault()
    {
        var options = new SecureStoreOptions { ServiceName = KeyringConnectionStore.Service };
        store = OperatingSystem.IsWindows() ? new WindowsCredentialManagerCredentialStore(options)
            : OperatingSystem.IsMacOS() ? new MacKeychainCredentialStore(options)
            : throw new PlatformNotSupportedException();
    }

    public string? Read(string key) => store.GetAsync(key).AsTask().GetAwaiter().GetResult();

    public void Write(string key, string value)
    {
        // Darkspyre chunks larger values on Windows. The catalog is updated in place,
        // so keep it within one atomic CredWrite rather than risk a torn index.
        if (OperatingSystem.IsWindows() && key == KeyringConnectionStore.Catalog && Encoding.UTF8.GetByteCount(value) > 2560)
            throw new InvalidDataException();
        store.SetAsync(key, value).AsTask().GetAwaiter().GetResult();
    }

    public void Delete(string key) => store.DeleteAsync(key).AsTask().GetAwaiter().GetResult();
}
