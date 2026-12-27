using TransportR.Client.Sessions;

namespace TransportR.Tests;

public class StreamEndTests
{
    [Theory]
    [InlineData(StreamOutcome.Ended, false, StreamEndAction.Reconnect)]
    [InlineData(StreamOutcome.Cancelled, false, StreamEndAction.Reconnect)]
    [InlineData(StreamOutcome.Gone, false, StreamEndAction.Fail)]
    [InlineData(StreamOutcome.Retryable, false, StreamEndAction.Reconnect)]
    [InlineData(StreamOutcome.Fatal, false, StreamEndAction.Fail)]
    [InlineData(StreamOutcome.Ended, true, StreamEndAction.Complete)]
    [InlineData(StreamOutcome.Cancelled, true, StreamEndAction.Reopen)]
    [InlineData(StreamOutcome.Gone, true, StreamEndAction.Complete)]
    [InlineData(StreamOutcome.Retryable, true, StreamEndAction.ReopenAfterPause)]
    [InlineData(StreamOutcome.Fatal, true, StreamEndAction.Fail)]
    public void TheEndOfAnAttempt_DependsOnItsOutcomeAndOnTheClosingPhase(object outcome, bool closing, object action)
    {
        Assert.Equal((StreamEndAction)action, StreamEnd.After((StreamOutcome)outcome, closing));
    }

    /// <summary>For an outcome added later: without an action, its session would throw at the end of every attempt.</summary>
    [Fact]
    public void EveryOutcome_HasAnAction()
    {
        foreach (var outcome in Enum.GetValues<StreamOutcome>())
        {
            StreamEnd.After(outcome, closing: false);
            StreamEnd.After(outcome, closing: true);
        }
    }
}
