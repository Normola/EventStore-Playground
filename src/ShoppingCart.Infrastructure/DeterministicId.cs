using System.Security.Cryptography;
using System.Text;

namespace ShoppingCart.Infrastructure;

/// <summary>
/// Name-based UUIDs (RFC 9562 version 5): the same inputs always give the same ID.
/// Event IDs derived from a command ID mean that retrying the exact same append is
/// recognised by KurrentDB as a duplicate instead of being written twice.
/// </summary>
public static class DeterministicId
{
    public static Guid Create(Guid @namespace, string name)
    {
        Span<byte> input = stackalloc byte[16 + Encoding.UTF8.GetByteCount(name)];
        @namespace.TryWriteBytes(input[..16], bigEndian: true, out _);
        Encoding.UTF8.GetBytes(name, input[16..]);

        Span<byte> hash = stackalloc byte[20];
        SHA1.HashData(input, hash);
        hash[6] = (byte)((hash[6] & 0x0F) | 0x50); // version 5
        hash[8] = (byte)((hash[8] & 0x3F) | 0x80); // RFC variant
        return new Guid(hash[..16], bigEndian: true);
    }

    /// <summary>The ID of the <paramref name="index"/>-th event written by a command.</summary>
    public static Guid ForEvent(Guid commandId, int index) => Create(commandId, $"event-{index}");
}
