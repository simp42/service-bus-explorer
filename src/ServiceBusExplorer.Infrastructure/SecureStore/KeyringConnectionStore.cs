using System.Text;
using System.Text.Json;

[assembly: System.Runtime.CompilerServices.InternalsVisibleTo("ServiceBusExplorer.Tests")]

namespace ServiceBusExplorer.Infrastructure;

public sealed class KeyringConnectionStore : ISavedConnectionStore
{
    internal const string Service = "ServiceBusExplorer.SavedConnections.v1";
    internal const string Catalog = "catalog";
    private readonly INativeKeyring? backend;

    public KeyringConnectionStore() { }
    internal KeyringConnectionStore(INativeKeyring keyring) => backend = keyring;

    public Task<IReadOnlyList<string>> ListAsync() =>
        Run<IReadOnlyList<string>>((_, entries) => entries.Keys.Order(StringComparer.OrdinalIgnoreCase).ToArray());

    public Task<string> ReadAsync(string name) => Run((ring, entries) =>
        ring.Read(Id(entries, name)) ?? throw new InvalidDataException());

    public Task SaveAsync(string name, string connectionString) => Run((ring, entries) =>
    {
        Validate(name);
        Validate(connectionString);
        string id = Guid.NewGuid().ToString("N");
        if (!entries.TryAdd(name, id)) throw new DuplicateName();

        // Reserve before writing the secret. An interrupted write leaves a deletable
        // reservation, never an unreachable password or an overwritten connection.
        Persist(ring, entries);
        try { ring.Write(id, connectionString); }
        catch
        {
            ring.Delete(id);
            entries.Remove(name);
            Persist(ring, entries);
            throw;
        }
        return true;
    });

    public Task DeleteAsync(string name) => Run((ring, entries) =>
    {
        ring.Delete(Id(entries, name));
        entries.Remove(name);
        Persist(ring, entries);
        return true;
    });

    private static void Persist(INativeKeyring ring, Dictionary<string, string> entries) =>
        ring.Write(Catalog, JsonSerializer.Serialize(entries));

    private static string Id(Dictionary<string, string> entries, string name)
    {
        Validate(name);
        return entries.TryGetValue(name, out var id) ? id : throw new MissingName();
    }

    private static void Validate(string value)
    {
        if (string.IsNullOrWhiteSpace(value) || value.Contains('\0')) throw new InvalidDataException();
        _ = new UTF8Encoding(false, true).GetByteCount(value);
    }

    private static Dictionary<string, string> Load(INativeKeyring ring)
    {
        var entries = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var json = ring.Read(Catalog);
        if (json is null) return entries;
        using var doc = JsonDocument.Parse(json);
        var ids = new HashSet<Guid>();
        foreach (var property in doc.RootElement.EnumerateObject())
        {
            Validate(property.Name);
            var id = property.Value.GetString();
            if (!Guid.TryParseExact(id, "N", out var guid) || guid.ToString("N") != id ||
                !ids.Add(guid) || !entries.TryAdd(property.Name, id!))
                throw new InvalidDataException();
        }
        return entries;
    }

    private Task<T> Run<T>(Func<INativeKeyring, Dictionary<string, string>, T> operation) => Task.Run(() =>
    {
        try
        {
            // Transactions span two native records. Serialize cooperating app processes,
            // not just calls on this instance. Never await while owning the mutex.
            using var mutex = new Mutex(false, @"Global\" + Service);
            try { mutex.WaitOne(); }
            catch (AbandonedMutexException) { /* ownership transferred */ }
            try
            {
                var ring = backend ?? OpenNativeStore();
                return operation(ring, Load(ring));
            }
            finally { mutex.ReleaseMutex(); }
        }
        catch (DuplicateName) { throw new InvalidOperationException("A saved connection already has that name."); }
        catch (MissingName) { throw new KeyNotFoundException("Saved connection not found."); }
        // Do not expose native or parser exception text to logs/UI.
        catch (Exception) { throw new InvalidOperationException("The secure saved connection store is unavailable."); }
    });

    private static INativeKeyring OpenNativeStore() =>
        OperatingSystem.IsLinux() ? LinuxSecretService.Open() : DesktopCredentialVault.Instance;

    private sealed class DuplicateName : Exception;
    private sealed class MissingName : Exception;
}

// null means definitively absent. Delete is idempotent for that case only.
internal interface INativeKeyring
{
    string? Read(string key);
    void Write(string key, string value);
    void Delete(string key);
}
