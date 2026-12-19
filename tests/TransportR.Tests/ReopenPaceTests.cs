using TransportR.Client.Sessions;

namespace TransportR.Tests;

public class ReopenPaceTests
{
    private static readonly TimeSpan Brief = TimeSpan.FromSeconds(1);

    private static double[] Losses(ReopenPace pace, int count, long batchesAdvanced = 0) =>
        [.. Enumerable.Range(0, count).Select(_ => pace.CeilingAfterLoss(batchesAdvanced, Brief).TotalSeconds)];

    [Fact]
    public void LossesThatProveNothing_AreSpacedFromTheSecond_UpToTheMaximum() =>
        Assert.Equal([0, 0.5, 1, 2, 4, 8, 8], Losses(new ReopenPace(), 7));

    [Fact]
    public void ABatchThatAdvanced_StartsOver_AndOnlyOnce()
    {
        var pace = new ReopenPace();
        Losses(pace, 4);

        Assert.Equal([0, 0.5, 1], Losses(pace, 3, batchesAdvanced: 1));
    }

    [Theory]
    [InlineData(29.9, 4)]
    [InlineData(30, 0)]
    public void StreamsThatHeld_StartOver(double heldSeconds, double expectedCeiling)
    {
        var pace = new ReopenPace();
        Losses(pace, 4);

        Assert.Equal(expectedCeiling, pace.CeilingAfterLoss(0, TimeSpan.FromSeconds(heldSeconds)).TotalSeconds);
    }
}
