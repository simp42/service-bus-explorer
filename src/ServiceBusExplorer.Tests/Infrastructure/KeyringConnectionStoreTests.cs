using ServiceBusExplorer.Infrastructure;

namespace ServiceBusExplorer.Tests.Infrastructure;

public class KeyringConnectionStoreTests
{
    [Test]
    public void CanConstructStoreWithoutOpeningAKeychain()
    {
        Assert.That(new KeyringConnectionStore(), Is.InstanceOf<ISavedConnectionStore>());
    }

    private sealed class MemoryRing : INativeKeyring
    {
        internal readonly Dictionary<string, string> Records = new();
        internal Func<string, bool> DenyRead = _ => false;
        internal Func<string, bool> DenyWrite = _ => false;
        public string? Read(string key) => DenyRead(key)
            ? throw new IOException("synthetic-sensitive-detail")
            : Records.GetValueOrDefault(key);
        public void Write(string key, string value)
        {
            if (DenyWrite(value)) throw new IOException("synthetic-sensitive-detail");
            Records[key] = value;
        }
        public void Delete(string key) => Records.Remove(key);
    }

    [Test]
    public async Task LabelsSurviveReopenAndCanBeListedWithoutReadingSecrets()
    {
        var ring = new MemoryRing();
        var store = new KeyringConnectionStore(ring);
        await store.SaveAsync("staging", "synthetic-value");
        store = new KeyringConnectionStore(ring);
        ring.DenyRead = key => ring.Records[key].Contains("synthetic-value");
        Assert.That(await store.ListAsync(), Is.EqualTo(new[] { "staging" }));
        ring.DenyRead = _ => false;
        Assert.That(await store.ReadAsync("staging"), Is.EqualTo("synthetic-value"));
        await store.DeleteAsync("staging");
        Assert.That(await store.ListAsync(), Is.Empty);
        Assert.ThrowsAsync<KeyNotFoundException>(() => store.ReadAsync("staging"));
        Assert.That(ring.Records.Values, Does.Not.Contain("synthetic-value"));
    }

    [Test]
    public async Task ConcurrentDuplicateSaveDoesNotReplaceWinner()
    {
        var ring = new MemoryRing();
        async Task<string?> Attempt(string value)
        {
            try { await new KeyringConnectionStore(ring).SaveAsync("same", value); return value; }
            catch (InvalidOperationException) { return null; }
        }
        var results = await Task.WhenAll(Attempt("first"), Attempt("second"));
        Assert.That(results.Count(x => x != null), Is.EqualTo(1));
        Assert.That(await new KeyringConnectionStore(ring).ReadAsync("same"), Is.EqualTo(results.Single(x => x != null)));
    }

    [Test]
    public void InaccessibleCatalogIsNotAnEmptyStore()
    {
        var ring = new MemoryRing { DenyRead = _ => true };
        var store = new KeyringConnectionStore(ring);
        Assert.ThrowsAsync<InvalidOperationException>(() => store.ListAsync());
        var error = Assert.ThrowsAsync<InvalidOperationException>(() => store.SaveAsync("label", "value"));
        Assert.That(error!.ToString(), Does.Not.Contain("synthetic-sensitive-detail"));
        Assert.That(ring.Records, Is.Empty);
    }

    [Test]
    public async Task FailedSecretWriteDoesNotLeaveAListedConnection()
    {
        var store = new KeyringConnectionStore(new MemoryRing { DenyWrite = value => value == "value" });
        Assert.ThrowsAsync<InvalidOperationException>(() => store.SaveAsync("label", "value"));
        Assert.That(await store.ListAsync(), Is.Empty);
    }

    [Test]
    public async Task CorruptMetadataIsNotReplaced()
    {
        var ring = new MemoryRing();
        var store = new KeyringConnectionStore(ring);
        await store.SaveAsync("label", "value");
        var catalog = ring.Records.Single(kv => kv.Value != "value").Key;
        ring.Records[catalog] = "{";
        Assert.ThrowsAsync<InvalidOperationException>(() => store.SaveAsync("new", "other"));
        Assert.That(ring.Records[catalog], Is.EqualTo("{"));
    }
}
