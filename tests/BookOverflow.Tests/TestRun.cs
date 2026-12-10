using TUnit.Core;

namespace BookOverflow.Tests;

/// <summary>Starts Kafka and the Schema Registry once for the test run, and stops them at the end.</summary>
public static class TestRun
{
    public static KafkaFixture Kafka { get; } = new KafkaFixture();

    [BeforeEvery(HookType.TestSession)]
    public static Task StartAsync(TestSessionContext context) => Kafka.InitializeAsync();

    [AfterEvery(HookType.TestSession)]
    public static Task StopAsync(TestSessionContext context) => Kafka.DisposeAsync();
}
