using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Azure;
using Azure.Core;
using Azure.Identity;
using CommunityToolkit.Mvvm.ComponentModel;
using CommunityToolkit.Mvvm.Input;
using ServiceBusExplorer.Core;
using ServiceBusExplorer.Core.Models;
using ServiceBusExplorer.Infrastructure;
using ServiceBusExplorer.Infrastructure.Models;

namespace ServiceBusExplorer.UI;

public partial class ConnectDialogViewModel : ObservableObject
{
    // Tab selection
    [ObservableProperty] private int selectedAuthTabIndex = 0;

    // Connection String tab
    [ObservableProperty] private string? connectionString;
    [ObservableProperty] private bool rememberConnection;
    [ObservableProperty] private string? profileName;
    [ObservableProperty] private IReadOnlyList<string> profiles = Array.Empty<string>();
    [ObservableProperty] private string? selectedProfile;

    // Azure Credentials tab
    [ObservableProperty] private string? @namespace;
    [ObservableProperty] private int selectedCredentialMethodIndex = 0;

    // Shared state
    [ObservableProperty] private bool isConnecting = false;
    [ObservableProperty] private string? errorMessage;

    public IRelayCommand CancelCommand  { get; }
    public IAsyncRelayCommand ConnectCommand { get; }

    private readonly Func<ServiceBusAuthContext, INamespaceProvider> _providerFactory;
    private readonly ISavedConnectionStore _store;
    private readonly ILogService _log;

    public ConnectDialogViewModel(Func<ServiceBusAuthContext, INamespaceProvider> providerFactory,
        ISavedConnectionStore store, ILogService log)
    {
        _store = store;
        _log = log;
        _providerFactory  = providerFactory;
        CancelCommand     = new RelayCommand(() => CloseRequested?.Invoke(this, (null, null)));
        ConnectCommand    = new AsyncRelayCommand(OnConnectAsync);
    }

    public event EventHandler<(IReadOnlyList<NamespaceEntity>? entities, ServiceBusAuthContext? authContext)>? CloseRequested;

    // SDK and keyring exception messages can contain their input. Only report app-authored messages.
    private void ReportFailure(string message)
    {
        ErrorMessage = message;
        _log.LogError(nameof(ConnectDialogViewModel), message);
    }

    partial void OnSelectedAuthTabIndexChanged(int value)
    {
        ErrorMessage = null;
        if (value == 2) RefreshProfilesCommand.Execute(null);
    }

    [RelayCommand]
    private async Task RefreshProfilesAsync()
    {
        IsConnecting = true;
        ErrorMessage = null;
        SelectedProfile = null;
        Profiles = Array.Empty<string>();
        try { Profiles = await _store.ListAsync(); }
        catch (Exception) { ReportFailure("Cannot list saved connections. Unlock your system keyring or use a one-time connection."); }
        finally { IsConnecting = false; }
    }

    [RelayCommand]
    private async Task ForgetProfileAsync()
    {
        if (SelectedProfile is not { } name) return;
        IsConnecting = true;
        ErrorMessage = null;
        try
        {
            await _store.DeleteAsync(name);
            await RefreshProfilesAsync();
        }
        catch (Exception) { ReportFailure("Could not forget the saved connection. Check your system keyring and try again."); }
        finally { IsConnecting = false; }
    }

    private async Task OnConnectAsync()
    {
        try
        {
            IsConnecting = true;
            ErrorMessage = null;

            // Create appropriate auth context based on selected tab
            ServiceBusAuthContext? authContext = null;
            string? input = ConnectionString;
            bool save = SelectedAuthTabIndex == 0 && RememberConnection;
            string? name = ProfileName?.Trim();
            if (save && string.IsNullOrEmpty(name))
            {
                ErrorMessage = "Enter a name for the saved connection.";
                return;
            }
            if (SelectedAuthTabIndex == 2)
            {
                if (SelectedProfile is not { } selected)
                {
                    ErrorMessage = "Select a saved connection first.";
                    return;
                }
                try { authContext = new ConnectionStringAuthContext(await _store.ReadAsync(selected)); }
                catch (Exception)
                {
                    ReportFailure("Cannot read the saved connection. Unlock your system keyring or use a one-time connection.");
                    return;
                }
            }
            else if (SelectedAuthTabIndex == 0)
            {
                // Connection String tab
                if (string.IsNullOrWhiteSpace(input))
                {
                    ErrorMessage = "Please enter a connection string.";
                    return;
                }
                authContext = new ConnectionStringAuthContext(input);
            }
            else
            {
                // Azure Credentials tab
                if (string.IsNullOrWhiteSpace(Namespace))
                {
                    ErrorMessage = "Please enter a Service Bus namespace.";
                    return;
                }

                if (!Namespace.Trim().EndsWith(".servicebus.windows.net", StringComparison.OrdinalIgnoreCase))
                {
                    ErrorMessage = "Namespace must be in format: myservicebus.servicebus.windows.net";
                    return;
                }

                TokenCredential credential = SelectedCredentialMethodIndex switch
                {
                    0 => new AzureCliCredential(),
                    _ => new InteractiveBrowserCredential(new InteractiveBrowserCredentialOptions
                    {
                        TenantId = "common",
                        ClientId = "04b07795-8ddb-461a-bbee-02f9e1bf7b46", // Azure CLI public client
                        RedirectUri = new Uri("http://localhost")
                    })
                };
                authContext = new TokenCredentialAuthContext(Namespace, credential);
            }

            // Test connection and retrieve entities
            await using var provider = _providerFactory(authContext);
            var service = new NamespaceService(provider, authContext);
            var entities = await service.GetEntitiesAsync();

            if (save)
            {
                try { await _store.SaveAsync(name!, input!); }
                catch (Exception)
                {
                    ReportFailure("Connected, but could not save the connection. Check the keyring and choose an unused name, or uncheck Save to connect without saving.");
                    return;
                }
            }
            ConnectionString = null;
            // Success! Pass both entities and auth context back
            CloseRequested?.Invoke(this, (entities, authContext));
        }
        catch (AuthenticationFailedException)
        {
            ReportFailure("Authentication failed. Check your credentials and namespace permissions.");
        }
        catch (RequestFailedException ex) when (ex.Status == 401 || ex.Status == 403)
        {
            ReportFailure("Access denied. Check your permissions for this Service Bus namespace.");
        }
        catch (OperationCanceledException)
        {
            ErrorMessage = "Authentication was cancelled. Please try again.";
        }
        catch (Exception)
        {
            ReportFailure("Connection failed. Check the namespace, credentials, and network connection.");
        }
        finally
        {
            IsConnecting = false;
        }
    }
}
