using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using LanMessenger;

Console.InputEncoding = Encoding.UTF8;
Console.OutputEncoding = Encoding.UTF8;

if (args is ["--help"] or ["-h"])
{
    Console.WriteLine("LanMessenger [--config путь.json] [--demo имя_узла]");
    return 0;
}

var startupOutput = new Output(Path.Combine(Environment.CurrentDirectory, "logs", $"startup-{Environment.ProcessId}.log"));
string? configPath = null;
string? demoPeer = null;
try
{
    for (int i = 0; i < args.Length; i += 2)
    {
        if (i + 1 == args.Length)
            throw new ArgumentException($"Отсутствует значение параметра {args[i]}.");
        switch (args[i])
        {
            case "--config": configPath = args[i + 1]; break;
            case "--demo" when PeerOptions.ValidName(args[i + 1]): demoPeer = args[i + 1]; break;
            default: throw new ArgumentException($"Некорректный параметр {args[i]}.");
        }
    }

    PeerOptions options = PeerOptions.Load(configPath);
    startupOutput = new Output(options.LogPath);
    using var node = new PeerNode(options, startupOutput);
    using var stop = new CancellationTokenSource();
    ConsoleCancelEventHandler cancel = (_, e) =>
    {
        e.Cancel = true;
        stop.Cancel();
    };
    Console.CancelKeyPress += cancel;
    try
    {
        if (!Console.IsOutputRedirected)
            Console.Title = $"P2P-мессенджер — {node.Name}";
        startupOutput.Write($"Узел {node.Name}. TCP {node.Endpoint}, обнаружение UDP :{options.DiscoveryPort}.");
        startupOutput.Write("Команды /peers, /send имя сообщение, /quit. Для остановки также подходит Ctrl+C.");

        Task workers = node.RunAsync(stop.Token);
        Task demo = demoPeer is null ? Task.CompletedTask : SendDemoAsync(demoPeer, node, startupOutput, stop.Token);
        try
        {
            await CommandsAsync(node, startupOutput, stop.Token);
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
        }
        finally
        {
            stop.Cancel();
            await Task.WhenAll(workers, demo);
        }
        startupOutput.Write("Работа завершена. Сетевые задачи остановлены.");
        return 0;
    }
    finally
    {
        Console.CancelKeyPress -= cancel;
    }
}
catch (Exception error) when (error is IOException or SocketException or ArgumentException or JsonException
    or UnauthorizedAccessException or System.Net.NetworkInformation.NetworkInformationException)
{
    startupOutput.Error("Запуск или работа узла", error);
    return 1;
}

static async Task CommandsAsync(PeerNode node, Output output, CancellationToken token)
{
    // Console.ReadLine can block inside an OS call. Keep it separate from cancellable network I/O.
    while (await Task.Run(Console.ReadLine, token).WaitAsync(token) is { } line)
    {
        string input = line.Trim();
        if (input.Length == 0) continue;
        if (input.Equals("/quit", StringComparison.OrdinalIgnoreCase)) return;
        if (input.Equals("/peers", StringComparison.OrdinalIgnoreCase))
        {
            Peer[] peers = node.Peers();
            output.Write($"Найдено соседей: {peers.Length}.");
            foreach (var peer in peers)
                output.Write($"  {peer.Name} ({peer.Endpoint}, ID {peer.ShortId})");
            continue;
        }

        string[] parts = input.Split(' ', 3, StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length != 3 || !parts[0].Equals("/send", StringComparison.OrdinalIgnoreCase)
            || !WireProtocol.ValidText(parts[2]))
        {
            output.Write($"Введите /send имя сообщение (до {WireProtocol.MaxTextLength} символов), /peers или /quit.");
            continue;
        }
        Peer[] matches = node.Peers().Where(p => p.Name.Equals(parts[1], StringComparison.OrdinalIgnoreCase)
            || p.ShortId.Equals(parts[1], StringComparison.OrdinalIgnoreCase)).ToArray();
        if (matches.Length != 1)
        {
            output.Write(matches.Length == 0 ? "Узел не найден. Проверьте /peers."
                : "Обнаружено несколько узлов. Укажите восьмизначный ID из /peers.");
            continue;
        }
        await SendAsync(node, matches[0], parts[2], output, token);
    }
}

static async Task SendDemoAsync(string recipient, PeerNode node, Output output, CancellationToken token)
{
    try
    {
        for (int attempt = 0; attempt < 120; attempt++)
        {
            var peer = node.Peers().FirstOrDefault(p => p.Name.Equals(recipient, StringComparison.OrdinalIgnoreCase));
            if (peer is not null)
            {
                string text = $"Привет, {peer.Name}! Проверка обмена, узел {node.Name}.";
                await SendAsync(node, peer, text, output, token);
                return;
            }
            await Task.Delay(250, token);
        }
        output.Error("Демонстрация", new TimeoutException($"Узел {recipient} не обнаружен."));
    }
    catch (OperationCanceledException) when (token.IsCancellationRequested)
    {
    }
}

static async Task SendAsync(PeerNode node, Peer peer, string text, Output output, CancellationToken token)
{
    try
    {
        await node.SendAsync(peer, text, token);
    }
    catch (OperationCanceledException) when (!token.IsCancellationRequested)
    {
        output.Error($"Отправка узлу {peer.Name}", new TimeoutException("Время ожидания доставки истекло."));
    }
    catch (Exception error) when (error is IOException or SocketException or InvalidDataException)
    {
        output.Error($"Отправка узлу {peer.Name}", error);
    }
}
