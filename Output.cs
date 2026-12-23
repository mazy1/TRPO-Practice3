namespace LanMessenger;

internal sealed class Output(string logPath)
{
    private readonly object gate = new();

    public void Write(string line)
    {
        lock (gate) Console.WriteLine(Line(line));
    }

    public void Error(string operation, Exception error)
    {
        lock (gate)
        {
            string message = Line($"Ошибка. {operation}. {error.Message.ReplaceLineEndings(" ")}");
            Console.Error.WriteLine(message);
            try
            {
                Directory.CreateDirectory(Path.GetDirectoryName(logPath)!);
                File.AppendAllText(logPath, message + Environment.NewLine);
            }
            catch (Exception logError) when (logError is IOException or UnauthorizedAccessException)
            {
                Console.Error.WriteLine(Line($"Ошибка записи журнала. {logError.Message}"));
            }
        }
    }

    private static string Line(string text) => $"[{DateTimeOffset.Now:yyyy-MM-dd HH:mm:ss}] {text}";
}
