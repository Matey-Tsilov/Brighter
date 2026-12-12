#region Licence

/* The MIT License (MIT)
Copyright © 2026 Matey Tsilov

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
THE SOFTWARE. */

#endregion

#nullable enable

using System.Collections.Specialized;
using System.Text.Json;
using System.Transactions;
using Paramore.Brighter;
using Paramore.Brighter.Extensions;
using Paramore.Brighter.MessageScheduler.Quartz;
using Paramore.Brighter.Observability;
using Paramore.Brighter.Scheduler.Events;
using Paramore.Brighter.Scheduler.Handlers;
using ParamoreBrighter.Quartz.Tests.TestDoubles;
using Polly.Registry;
using Quartz;
using Quartz.Impl.Matchers;

namespace ParamoreBrighter.Quartz.Tests;

[Collection("Scheduler")]
public class QuartzBrighterJobCompletionTests
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task When_a_scheduled_job_sends_its_message_or_request_should_complete_without_error(bool scheduleMessage)
    {
        //Arrange
        IAmACommandProcessor? processor = null;
        var quartz = await SchedulerBuilder.Create(new NameValueCollection
            { ["quartz.scheduler.instanceName"] = $"completion-{Guid.NewGuid():N}" })
            .UseJobFactory<BrighterResolver>().Build().GetScheduler();
        var listener = new JobCompletionListener();
        quartz.ListenerManager.AddJobListener(listener, GroupMatcher<JobKey>.AnyGroup());
        var factory = new QuartzSchedulerFactory(quartz);
        var bus = new InternalBus();
        var topic = new RoutingKey($"completion-{Guid.NewGuid():N}");
        var publications = new[] { new Publication { Topic = topic, RequestType = typeof(MyEvent) } };
        var producerRegistry = new InMemoryProducerRegistryFactory(bus, publications, InstrumentationOptions.None).Create();
        using var mappers = new MessageMapperRegistry(
            new SimpleMessageMapperFactory(_ => new MyEventMessageMapper()),
            new SimpleMessageMapperFactoryAsync(_ => new MyEventMessageMapperAsync()));
        mappers.RegisterAsync<MyEvent, MyEventMessageMapperAsync>();
        using var mediator = new OutboxProducerMediator<Message, CommittableTransaction>(producerRegistry,
            new ResiliencePipelineRegistry<string>().AddBrighterDefault(), mappers,
            new EmptyMessageTransformerFactory(), new EmptyMessageTransformerFactoryAsync(), null,
            new FindPublicationByPublicationTopicOrRequestType());
        var subscribers = new SubscriberRegistry();
        subscribers.RegisterAsync<FireSchedulerMessage, FireSchedulerMessageHandler>();
        subscribers.RegisterAsync<FireSchedulerRequest, FireSchedulerRequestHandler>();
        processor = new CommandProcessor(subscribers,
            new SimpleHandlerFactoryAsync(type => type == typeof(FireSchedulerMessageHandler)
                ? new FireSchedulerMessageHandler(processor!)
                : new FireSchedulerRequestHandler(processor!)),
            new InMemoryRequestContextFactory(), new PolicyRegistry(), new ResiliencePipelineRegistry<string>(),
            mediator, factory);
        BrighterResolver.Processor = processor;
        var request = new MyEvent();
        var delay = TimeSpan.FromSeconds(1);

        try
        {
            await quartz.Start();

            //Act
            if (scheduleMessage)
            {
                var message = new Message(
                    new MessageHeader(messageId: request.Id, topic: topic, messageType: MessageType.MT_EVENT),
                    new MessageBody(JsonSerializer.Serialize(request)));
                var messageScheduler = (IAmAMessageSchedulerAsync)factory.Create(processor);
                await messageScheduler.ScheduleAsync(message, delay);
            }
            else
            {
                var requestScheduler = factory.CreateAsync(processor);
                await requestScheduler.ScheduleAsync(request, RequestSchedulerType.Post, delay);
            }

            var jobException = await listener.JobWasExecutedTask.WaitAsync(TimeSpan.FromSeconds(15));

            //Assert
            Assert.Null(jobException);
            var sent = Assert.Single(bus.Stream(topic));
            Assert.Equal(request.Id, sent.Id);
        }
        finally
        {
            await quartz.Shutdown(waitForJobsToComplete: true);
        }
    }
}
