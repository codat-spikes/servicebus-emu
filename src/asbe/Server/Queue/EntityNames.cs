// Naming policy for messaging entities: queues, topics, subscriptions and rules.
//
// Azure Service Bus — and Microsoft's own emulator — resolve entity names
// CASE-INSENSITIVELY. Verified against the emulator (mcr.microsoft.com/azure-messaging/
// servicebus-emulator:2.0.0): a topology declaring `casetesttopic` / subscription
// `Case.Sub` / queue `casetestqueue` happily serves a send to `CaseTestTopic`, a receive
// from `casetesttopic/Subscriptions/case.sub`, and a send to `CASETESTQUEUE` — each
// resolving to the SAME entity, while a genuinely absent name still fails with
// MessagingEntityNotFound. The same tests run against a real namespace via
// `Transport.Azure` (see CaseInsensitivityTests).
//
// This matters because it is normal for a service's entity names to be declared in one
// casing (IaC/config, often all-lowercase) and used in another by client code. On real
// Service Bus that mismatch is invisible. Comparing case-sensitively here would make asbe
// reject topologies that work in production — and worse, because the AMQP attach path
// auto-creates queues on miss, a mismatched name silently produced a SHADOW entity that
// nothing published to and nothing read from, so a service simply received no messages.
//
// Applies to entity names ONLY. Message content is unaffected: session ids, message ids
// (duplicate detection) and application-property comparisons stay case-sensitive, matching
// Service Bus.
static class EntityNames
{
    public static readonly StringComparer Comparer = StringComparer.OrdinalIgnoreCase;

    // For sub-address matching (`/Subscriptions/`, `/$DeadLetterQueue`, `/$management`),
    // which clients also send in varying casing — the Azure SDK emits `/$deadletterqueue`
    // lower-cased, for instance.
    public const StringComparison Comparison = StringComparison.OrdinalIgnoreCase;
}
