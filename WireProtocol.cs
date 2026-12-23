using System.Buffers.Binary;
using System.Text.Json;

namespace LanMessenger;

internal sealed record Announcement(string Protocol, Guid Id, string Name, int Port);
internal sealed record Message(string Protocol, Guid SenderId, string Sender, string Text);

internal static class WireProtocol
{
    public const string Id = "lan-messenger-v1";
    public const int MaxTextLength = 1500;
    public const int MaxAnnouncementLength = 512;
    private const int MaxFrameLength = 16 * 1024;
    private const byte Accepted = 0x06;

    public static bool ValidText(string? text) =>
        !string.IsNullOrWhiteSpace(text) && text.Length <= MaxTextLength && !text.Any(char.IsControl);

    public static async Task<Message> ReadMessageAsync(Stream stream, CancellationToken token)
    {
        byte[] header = new byte[4];
        await stream.ReadExactlyAsync(header, token);
        int length = BinaryPrimitives.ReadInt32BigEndian(header);
        if (length is <= 0 or > MaxFrameLength)
            throw new InvalidDataException("Недопустимый размер кадра TCP.");
        byte[] body = new byte[length];
        await stream.ReadExactlyAsync(body, token);
        var message = JsonSerializer.Deserialize<Message>(body);
        if (message is null || message.Protocol != Id || message.SenderId == Guid.Empty
            || !PeerOptions.ValidName(message.Sender) || !ValidText(message.Text))
            throw new InvalidDataException("Недопустимое сообщение TCP.");
        return message;
    }

    public static async Task SendMessageAsync(Stream stream, Message message, CancellationToken token)
    {
        byte[] body = JsonSerializer.SerializeToUtf8Bytes(message);
        byte[] header = new byte[4];
        BinaryPrimitives.WriteInt32BigEndian(header, body.Length);
        await stream.WriteAsync(header, token);
        await stream.WriteAsync(body, token);
        byte[] response = new byte[1];
        await stream.ReadExactlyAsync(response, token);
        if (response[0] != Accepted)
            throw new InvalidDataException("Другой узел не подтвердил приём сообщения.");
    }

    public static ValueTask AcknowledgeAsync(Stream stream, CancellationToken token) =>
        stream.WriteAsync(new byte[] { Accepted }.AsMemory(), token);
}
