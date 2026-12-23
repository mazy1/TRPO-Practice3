using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;

namespace LanMessenger;

internal sealed record Peer(Guid Id, string Name, IPEndPoint Endpoint, long LastSeen)
{
    public string ShortId => Id.ToString("N")[..8];
}

internal sealed class PeerNode : IDisposable
{
    private const int ConnectionTimeoutMs = 4000;
    private const int PeerLeaseMs = 8500;
    private const int ReceiveWorkers = 4;
    private readonly ConcurrentDictionary<Guid, Peer> peers = new();
    private readonly Guid id = Guid.NewGuid();
    private readonly PeerOptions options;
    private readonly Output output;
    private readonly LanInterface[] interfaces;
    private readonly TcpListener listener;
    private readonly UdpClient discoveryReceiver = new(AddressFamily.InterNetwork);

    public PeerNode(PeerOptions options, Output output)
    {
        this.options = options;
        this.output = output;
        listener = new TcpListener(options.ListenAddress, options.TcpPort);
        try
        {
            interfaces = options.Interfaces();
            if (interfaces.Length == 0)
                throw new ArgumentException("Для выбранного IPv4-адреса нет активного интерфейса.");
            listener.Start(16);
            discoveryReceiver.ExclusiveAddressUse = false;
            discoveryReceiver.Client.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, true);
            discoveryReceiver.Client.Bind(new IPEndPoint(IPAddress.Any, options.DiscoveryPort));
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    public string Name => options.Name;
    public IPEndPoint Endpoint => (IPEndPoint)listener.LocalEndpoint;

    public Task RunAsync(CancellationToken token)
    {
        var tasks = new List<Task> { DiscoverAsync(token), AnnounceAsync(token) };
        for (int i = 0; i < ReceiveWorkers; i++)
            tasks.Add(ReceiveMessagesAsync(token));
        return Task.WhenAll(tasks);
    }

    public Peer[] Peers()
    {
        foreach (var entry in peers)
        {
            if (Environment.TickCount64 - entry.Value.LastSeen >= PeerLeaseMs)
                peers.TryRemove(entry);
        }
        return peers.Values.Where(p => Environment.TickCount64 - p.LastSeen < PeerLeaseMs)
            .OrderBy(p => p.Name, StringComparer.OrdinalIgnoreCase).ToArray();
    }

    public async Task SendAsync(Peer peer, string text, CancellationToken token)
    {
        var local = interfaces.FirstOrDefault(network => network.Contains(peer.Endpoint.Address))
            ?? throw new IOException("Адрес узла находится вне локальной сети.");
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(ConnectionTimeoutMs);
        using var client = new TcpClient(new IPEndPoint(local.Address, 0));
        await client.ConnectAsync(peer.Endpoint.Address, peer.Endpoint.Port, timeout.Token);
        await WireProtocol.SendMessageAsync(client.GetStream(),
            new Message(WireProtocol.Id, id, Name, text), timeout.Token);
        output.Write($"Вы → {peer.Name}: {text}  [доставлено]");
    }

    public void Dispose()
    {
        listener.Stop();
        discoveryReceiver.Dispose();
    }

    private async Task DiscoverAsync(CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            try
            {
                var datagram = await discoveryReceiver.ReceiveAsync(token);
                var address = datagram.RemoteEndPoint.Address;
                if (datagram.Buffer.Length > WireProtocol.MaxAnnouncementLength
                    || !interfaces.Any(network => network.Contains(address)))
                    continue;

                Announcement? announcement;
                try
                {
                    announcement = JsonSerializer.Deserialize<Announcement>(datagram.Buffer);
                }
                catch (JsonException)
                {
                    continue;
                }
                if (announcement is null || announcement.Protocol != WireProtocol.Id || announcement.Id == id
                    || announcement.Id == Guid.Empty || !PeerOptions.ValidName(announcement.Name)
                    || announcement.Port is < 1 or > 65535)
                    continue;

                var peer = new Peer(announcement.Id, announcement.Name, new IPEndPoint(address, announcement.Port),
                    Environment.TickCount64);
                if (peers.TryAdd(peer.Id, peer))
                    output.Write($"Обнаружен по UDP: {peer.Name} ({peer.Endpoint}, ID {peer.ShortId}).");
                else
                    peers[peer.Id] = peer;
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                return;
            }
            catch (SocketException error)
            {
                output.Error("Приём UDP", error);
                if (!await PauseAsync(1000, token)) return;
            }
        }
    }

    private async Task AnnounceAsync(CancellationToken token)
    {
        byte[] payload = JsonSerializer.SerializeToUtf8Bytes(new Announcement(WireProtocol.Id, id, Name, Endpoint.Port));
        var senders = new List<(UdpClient Socket, IPEndPoint Destination)>();
        try
        {
            foreach (var network in interfaces)
            {
                try
                {
                    var sender = new UdpClient(new IPEndPoint(network.Address, 0));
                    var destination = new IPEndPoint(network.BroadcastAddress, options.DiscoveryPort);
                    senders.Add((sender, destination));
                    sender.EnableBroadcast = true;
                }
                catch (SocketException error)
                {
                    output.Error($"Настройка UDP для {network.Address}", error);
                }
            }
            do
            {
                foreach (var (socket, destination) in senders)
                {
                    try
                    {
                        await socket.SendAsync(payload.AsMemory(), destination, token);
                    }
                    catch (OperationCanceledException) when (token.IsCancellationRequested)
                    {
                        return;
                    }
                    catch (SocketException error)
                    {
                        output.Error($"Отправка объявления UDP на {destination}", error);
                    }
                }
                Peers();
            } while (await PauseAsync(2000, token));
        }
        finally
        {
            foreach (var (socket, _) in senders)
                socket.Dispose();
        }
    }

    private async Task ReceiveMessagesAsync(CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            try
            {
                using var client = await listener.AcceptTcpClientAsync(token);
                var remote = (IPEndPoint)client.Client.RemoteEndPoint!;
                if (!interfaces.Any(network => network.Contains(remote.Address)))
                    continue;

                using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
                timeout.CancelAfter(ConnectionTimeoutMs);
                var stream = client.GetStream();
                var message = await WireProtocol.ReadMessageAsync(stream, timeout.Token);
                output.Write($"{message.Sender} → Вы: {message.Text}");
                await WireProtocol.AcknowledgeAsync(stream, timeout.Token);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                return;
            }
            catch (OperationCanceledException)
            {
                output.Error("Приём TCP", new TimeoutException("Время чтения сообщения истекло."));
            }
            catch (Exception error) when (error is IOException or SocketException or JsonException or InvalidDataException)
            {
                output.Error("Приём TCP", error);
                if (error is SocketException && !await PauseAsync(1000, token)) return;
            }
        }
    }

    private static async Task<bool> PauseAsync(int delay, CancellationToken token)
    {
        try
        {
            await Task.Delay(delay, token);
            return true;
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            return false;
        }
    }
}
