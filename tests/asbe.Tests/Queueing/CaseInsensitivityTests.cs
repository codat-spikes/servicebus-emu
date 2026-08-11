using Azure.Messaging.ServiceBus;
using Xunit;

namespace Queueing;

// Entity names are case-insensitive on Azure Service Bus and on Microsoft's emulator, so
// they must be here too — see EntityNames for why this matters in practice. Every test runs
// against both transports, so `Transport.Azure` (needs ServiceBus:ConnectionString in
// appsettings.test.json) is the parity proof against a real namespace.
public sealed class CaseInsensitivityTests
{
    [Theory(Timeout = 60_000)]
    [Trait("Category", "Core")]
    [Trait("Speed", "Fast")]
    [MemberData(nameof(TestData.Transports), MemberType = typeof(TestData))]
    public async Task Queue_SendAndReceive_ResolveSameEntityAcrossCasings(Transport transport)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var fx = await TestQueue.CreateAsync(transport, TestData.DefaultOptions, ct);

        // Declared name is lower-case; send using upper-case.
        await using var sender = fx.Client.CreateSender(fx.Name.ToUpperInvariant());
        await sender.SendMessageAsync(new ServiceBusMessage("case-insensitive-queue"), ct);

        // Receiving under the declared casing proves it went to the SAME entity rather than
        // to a second, silently-created one.
        await using var receiver = fx.Client.CreateReceiver(fx.Name);
        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(msg);
        Assert.Equal("case-insensitive-queue", msg!.Body.ToString());
        await receiver.CompleteMessageAsync(msg, ct);
    }

    [Theory(Timeout = 60_000)]
    [Trait("Category", "Core")]
    [Trait("Speed", "Fast")]
    [MemberData(nameof(TestData.Transports), MemberType = typeof(TestData))]
    public async Task Topic_SendWithDifferentCasing_ResolvesDeclaredTopic(Transport transport)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var fx = await TestTopic.CreateAsync(transport, [("sub", TestData.DefaultOptions)], ct);

        await using var sender = fx.Client.CreateSender(fx.TopicName.ToUpperInvariant());
        await sender.SendMessageAsync(new ServiceBusMessage("case-insensitive-topic"), ct);

        await using var receiver = fx.Client.CreateReceiver(fx.TopicName, "sub");
        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(msg);
        Assert.Equal("case-insensitive-topic", msg!.Body.ToString());
        await receiver.CompleteMessageAsync(msg, ct);
    }

    [Theory(Timeout = 60_000)]
    [Trait("Category", "Core")]
    [Trait("Speed", "Fast")]
    [MemberData(nameof(TestData.Transports), MemberType = typeof(TestData))]
    public async Task Subscription_ReceiveWithDifferentCasing_ResolvesDeclaredSubscription(Transport transport)
    {
        var ct = TestContext.Current.CancellationToken;
        // Declared mixed-case, consumed lower-case — the exact shape that broke the Engine,
        // where IaC declared a lower-case topic and the client asked in PascalCase.
        await using var fx = await TestTopic.CreateAsync(transport, [("Mixed.Sub", TestData.DefaultOptions)], ct);

        await using var sender = fx.Client.CreateSender(fx.TopicName);
        await sender.SendMessageAsync(new ServiceBusMessage("case-insensitive-subscription"), ct);

        await using var receiver = fx.Client.CreateReceiver(fx.TopicName, "mixed.sub");
        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(msg);
        Assert.Equal("case-insensitive-subscription", msg!.Body.ToString());
        await receiver.CompleteMessageAsync(msg, ct);
    }

    [Theory(Timeout = 60_000)]
    [Trait("Category", "Core")]
    [Trait("Speed", "Fast")]
    [MemberData(nameof(TestData.Transports), MemberType = typeof(TestData))]
    public async Task DeadLetterSubAddress_WithLowercaseSuffix_ResolvesDeadLetterQueue(Transport transport)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var fx = await TestQueue.CreateAsync(transport, TestData.DefaultOptions, ct);

        await using var sender = fx.Client.CreateSender(fx.Name);
        await sender.SendMessageAsync(new ServiceBusMessage("to-dlq"), ct);

        await using var receiver = fx.Client.CreateReceiver(fx.Name);
        var msg = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(msg);
        await receiver.DeadLetterMessageAsync(msg!, cancellationToken: ct);

        // Entity name upper-cased AND the sub-address lower-cased. The Azure SDK itself emits
        // `/$deadletterqueue`, so matching this suffix case-sensitively meant the whole path
        // was treated as a queue name.
        await using var dlq = fx.Client.CreateReceiver($"{fx.Name.ToUpperInvariant()}/$deadletterqueue");
        var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(10), ct);
        Assert.NotNull(dead);
        Assert.Equal("to-dlq", dead!.Body.ToString());
        await dlq.CompleteMessageAsync(dead, ct);
    }

    // Local-only: asserts the absence of the shadow entity. The AMQP attach path auto-creates
    // a queue when an address doesn't resolve, so a case-mismatched topic send used to create
    // a QUEUE shadowing the topic — the publish "succeeded" and every subscriber got nothing.
    [Fact(Timeout = 60_000)]
    [Trait("Category", "Core")]
    [Trait("Speed", "Fast")]
    public async Task TopicSend_WithDifferentCasing_DoesNotAutoCreateShadowQueue()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var fx = await TestTopic.CreateAsync(Transport.Local, [("sub", TestData.DefaultOptions)], ct);

        await using var sender = fx.Client.CreateSender(fx.TopicName.ToUpperInvariant());
        await sender.SendMessageAsync(new ServiceBusMessage("no-shadow"), ct);

        var shadows = LocalServer.Server.ListQueueNames()
            .Where(n => n.Contains(fx.TopicName, StringComparison.OrdinalIgnoreCase))
            .ToArray();
        Assert.Empty(shadows);
    }
}
