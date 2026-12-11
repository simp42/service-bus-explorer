namespace ServiceBusExplorer.Infrastructure;

public interface ISavedConnectionStore
{
    Task<IReadOnlyList<string>> ListAsync();
    Task<string> ReadAsync(string name);
    Task SaveAsync(string name, string connectionString);
    Task DeleteAsync(string name);
}
