using Deployagram.TUnit;
using TUnit.Core;

namespace BookOverflow.Tests;

/// <summary>Marks each test's end on the Collector, as "TestClass.TestMethod".</summary>
public static class DeployagramInstrumentation
{
    [AfterEvery(HookType.Test)]
    public static Task MarkTestEnd(TestContext context) =>
        DeployagramTestMarks.MarkEndAsync(context.Metadata.TestDetails.ClassType.Name + "." + context.Metadata.TestName);
}
