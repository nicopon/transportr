namespace TransportR.Hub.Models;

/// <summary>
/// Represents the sender and receiver of a transfer.
/// </summary>
internal record TransferParticipants(Guid SenderId, Guid ReceiverId);
