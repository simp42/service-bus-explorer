using System.Security.Cryptography;
using System.Text;
using DBus.Services.Secrets;

namespace ServiceBusExplorer.Infrastructure;

// Called only under the worker's cross-process mutex. Pin the default collection for
// the transaction; switching collections between catalog and secret could orphan data.
internal sealed class LinuxSecretService(Collection collection) : INativeKeyring
{
    private static SecretService? session;
    private static readonly UTF8Encoding Utf8 = new(false, true);
    private const string ContentType = "text/plain; charset=utf-8";

    internal static LinuxSecretService Open()
    {
        // The wrapper has no session disposal API. Reuse its D-Bus connection.
        session ??= SecretService.ConnectAsync(EncryptionType.Dh).GetAwaiter().GetResult();
        var collection = session.GetDefaultCollectionAsync().GetAwaiter().GetResult();
        return new(collection ?? throw new IOException());
    }

    private static Dictionary<string, string> Attributes(string key) =>
        new() { ["service"] = KeyringConnectionStore.Service, ["account"] = key };

    private Item? Find(string key)
    {
        if (collection.IsLockedAsync().GetAwaiter().GetResult()) throw new IOException();
        var items = collection.SearchItemsAsync(Attributes(key)).GetAwaiter().GetResult();
        var item = items.SingleOrDefault(); // Ambiguous identity must not permit replacement.
        if (collection.IsLockedAsync().GetAwaiter().GetResult() ||
            (item != null && item.IsLockedAsync().GetAwaiter().GetResult())) throw new IOException();
        return item;
    }

    public string? Read(string key)
    {
        var item = Find(key);
        if (item == null) return null;
        var bytes = item.GetSecretAsync().GetAwaiter().GetResult();
        try { return Utf8.GetString(bytes); }
        finally { CryptographicOperations.ZeroMemory(bytes); }
    }

    public void Write(string key, string value)
    {
        var item = Find(key);
        var bytes = Utf8.GetBytes(value);
        try
        {
            if (item != null) item.SetSecret(bytes, ContentType).GetAwaiter().GetResult();
            else if (collection.CreateItemAsync("Service Bus Explorer", Attributes(key), bytes, ContentType, replace: false)
                .GetAwaiter().GetResult() == null) throw new IOException();
        }
        finally { CryptographicOperations.ZeroMemory(bytes); }
    }

    public void Delete(string key)
    {
        var item = Find(key);
        if (item == null) return;
        item.DeleteAsync().GetAwaiter().GetResult();
        // The wrapper returns normally even if a delete prompt was dismissed.
        if (Find(key) != null) throw new IOException();
    }
}
