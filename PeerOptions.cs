using System.Net;
using System.Net.NetworkInformation;
using System.Net.Sockets;
using System.Text.Json;

namespace LanMessenger;

internal sealed record PeerOptions(
    string Name, IPAddress ListenAddress, int TcpPort, int DiscoveryPort, string LogPath)
{
    public static PeerOptions Load(string? path)
    {
        var defaults = new Config();
        Config config = path is null ? defaults : JsonSerializer.Deserialize<Config>(
            File.ReadAllText(path), new JsonSerializerOptions { PropertyNameCaseInsensitive = true })
            ?? throw new ArgumentException("Ожидается объект JSON в файле конфигурации.");
        var address = IPAddress.TryParse(config.Address, out var parsed)
            && parsed.AddressFamily == AddressFamily.InterNetwork
            ? parsed : throw new ArgumentException("Укажите IPv4-адрес в поле address.");
        if (config.TcpPort is < 0 or > 65535 || config.DiscoveryPort is < 1024 or > 65535)
            throw new ArgumentException("Проверьте диапазоны портов: tcpPort 0–65535, discoveryPort 1024–65535.");
        string host = new(Environment.MachineName.Where(char.IsLetterOrDigit).Take(20).ToArray());
        string name = config.Name?.Trim() ?? $"{host}-{Environment.ProcessId}";
        if (!ValidName(name))
            throw new ArgumentException("Имя узла должно содержать 1–40 букв, цифр, дефисов или знаков подчёркивания.");
        string logPath = config.LogPath ?? Path.Combine("logs", $"{name}-{Environment.ProcessId}.log");
        string basePath = path is null ? Environment.CurrentDirectory : Path.GetDirectoryName(Path.GetFullPath(path))!;
        return new PeerOptions(name, address, config.TcpPort, config.DiscoveryPort, Path.GetFullPath(logPath, basePath));
    }

    public static bool ValidName(string? name) =>
        name is { Length: > 0 and <= 40 }
        && name.All(c => char.IsLetterOrDigit(c) || c is '-' or '_');

    public LanInterface[] Interfaces()
    {
        var interfaces = new List<LanInterface>();
        if (ListenAddress.Equals(IPAddress.Any) || IPAddress.IsLoopback(ListenAddress))
            interfaces.Add(new LanInterface(IPAddress.Loopback, IPAddress.Parse("255.0.0.0")));

        foreach (var adapter in NetworkInterface.GetAllNetworkInterfaces())
        {
            if (adapter.OperationalStatus != OperationalStatus.Up || adapter.NetworkInterfaceType == NetworkInterfaceType.Loopback)
                continue;
            foreach (var local in adapter.GetIPProperties().UnicastAddresses)
            {
                if (local.Address.AddressFamily == AddressFamily.InterNetwork
                    && (ListenAddress.Equals(IPAddress.Any) || ListenAddress.Equals(local.Address))
                    && !local.IPv4Mask.Equals(IPAddress.Broadcast))
                    interfaces.Add(new LanInterface(local.Address, local.IPv4Mask));
            }
        }
        return interfaces.Distinct().ToArray();
    }

    private sealed record Config
    {
        public string? Name { get; init; }
        public string Address { get; init; } = "0.0.0.0";
        public int TcpPort { get; init; }
        public int DiscoveryPort { get; init; } = 45432;
        public string? LogPath { get; init; }
    }
}

internal sealed record LanInterface(IPAddress Address, IPAddress Mask)
{
    public IPAddress BroadcastAddress
    {
        get
        {
            byte[] local = Address.GetAddressBytes();
            byte[] mask = Mask.GetAddressBytes();
            return new IPAddress(local.Select((b, i) => (byte)(b | ~mask[i])).ToArray());
        }
    }

    public bool Contains(IPAddress remote)
    {
        byte[] local = Address.GetAddressBytes();
        byte[] mask = Mask.GetAddressBytes();
        byte[] source = remote.GetAddressBytes();
        if (source.Length != local.Length)
            return false;
        for (int i = 0; i < local.Length; i++)
            if ((local[i] & mask[i]) != (source[i] & mask[i]))
                return false;
        return true;
    }
}
