namespace SocialNetwork.Contracts;

//public record PostCreatedEvent(long PostId, long AuthorId, string Text, long Timestamp);
// Изменили AuthorId с long на Guid
public record PostCreatedEvent(long PostId, Guid AuthorId, string Text, long Timestamp);
