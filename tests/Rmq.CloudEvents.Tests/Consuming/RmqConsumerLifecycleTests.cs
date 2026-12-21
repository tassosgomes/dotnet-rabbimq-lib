using FluentAssertions;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using RabbitMQ.Client;
using Rmq.CloudEvents.CloudEvents;
using Rmq.CloudEvents.Configuration;
using Rmq.CloudEvents.Connection;
using Rmq.CloudEvents.Consuming;
using Rmq.CloudEvents.Infrastructure;
using Xunit;

namespace Rmq.CloudEvents.Tests.Consuming;

public sealed class RmqConsumerLifecycleTests
{
    [Fact]
    public async Task StopAsync_AfterDisposeAsync_ShouldNotThrow()
    {
        var consumer = CreateConsumer();

        await consumer.DisposeAsync();
        var act = async () => await consumer.StopAsync();

        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task StopAsync_AfterStartedAndDisposed_ShouldNotThrow()
    {
        var consumer = CreateConsumer(withChannel: true);

        await consumer.StartAsync();
        await consumer.DisposeAsync();
        var act = async () => await consumer.StopAsync();

        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task DisposeAsync_CalledTwice_ShouldNotThrow()
    {
        var consumer = CreateConsumer();

        await consumer.DisposeAsync();
        var act = async () => await consumer.DisposeAsync();

        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task StartAsync_AfterDisposeAsync_ShouldThrowObjectDisposedException()
    {
        var consumer = CreateConsumer();

        await consumer.DisposeAsync();
        var act = async () => await consumer.StartAsync();

        await act.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task ConcurrentStopAndDispose_ShouldNotThrow()
    {
        var consumer = CreateConsumer(withChannel: true);

        await consumer.StartAsync();
        var act = async () => await Task.WhenAll(
            Task.Run(async () => await consumer.StopAsync()),
            Task.Run(async () => await consumer.DisposeAsync()),
            Task.Run(async () => await consumer.StopAsync()),
            Task.Run(async () => await consumer.DisposeAsync()));

        await act.Should().NotThrowAsync();
    }

    private static RmqConsumer<TestPayload> CreateConsumer(bool withChannel = false)
    {
        var channelMock = new Mock<IChannel>();
        channelMock.SetupGet(x => x.IsOpen).Returns(true);
        channelMock
            .Setup(x => x.BasicConsumeAsync(
                It.IsAny<string>(),
                It.IsAny<bool>(),
                It.IsAny<string>(),
                It.IsAny<bool>(),
                It.IsAny<bool>(),
                It.IsAny<IDictionary<string, object?>?>(),
                It.IsAny<IAsyncBasicConsumer>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync("consumer-tag");
        channelMock
            .Setup(x => x.BasicCancelAsync(It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);
        channelMock
            .Setup(x => x.CloseAsync(It.IsAny<ushort>(), It.IsAny<string>(), It.IsAny<bool>(), It.IsAny<CancellationToken>()))
            .Returns(Task.CompletedTask);

        var connectionManagerMock = new Mock<IRmqConnectionManager>();
        var connectionMock = new Mock<IConnection>();
        connectionManagerMock.Setup(x => x.GetConnectionAsync(It.IsAny<CancellationToken>())).ReturnsAsync(connectionMock.Object);
        connectionManagerMock.Setup(x => x.CreateChannelAsync(It.IsAny<CancellationToken>())).ReturnsAsync(channelMock.Object);

        var queueManagerMock = new Mock<IQueueManager>();

        return new RmqConsumer<TestPayload>(
            connectionManagerMock.Object,
            queueManagerMock.Object,
            new Mock<ICloudEventWrapper>().Object,
            (_, _, _) => Task.CompletedTask,
            new RmqOptions(),
            "orders",
            NullLogger<RmqConsumer<TestPayload>>.Instance);
    }

    public sealed record TestPayload(int Id);
}
