using System.Net.Http.Headers;
using System.Text;
using System.Web;
using Microsoft.Extensions.Logging;
using PolyBus.Transport.Transactions.Messages.Handlers.Serializers;

namespace PolyBus.Transport.RabbitMq;

class TestEnvironment
{
    public ILoggerFactory LoggerFactory { get; } = Microsoft.Extensions.Logging.LoggerFactory.Create(builder =>
    {
        builder.AddProvider(new TestContextLoggerProvider());
    });
    public TestEndpoint Alpha { get; } = new();
    public TestEndpoint Beta { get; } = new();
    public string ConnectionString => Environment.GetEnvironmentVariable("RABBITMQ_CONNECTION_STRING")
                                      ?? "amqp://guest:guest@localhost:5672";
    public string Vhost { get; } = $"/dotnet-{NUnit.Framework.TestContext.CurrentContext.Test.ID}";

    public async Task Setup()
    {
        await CreateVhost();
        await SetupEndpoint(Alpha, "alpha");
        await SetupEndpoint(Beta, "beta");
    }

    async Task CreateVhost()
    {
        var uri = new Uri(ConnectionString);
        var vhost = HttpUtility.UrlPathEncode(Vhost.TrimStart('/'));
        using var client = new HttpClient
        {
            BaseAddress = new($"http://{uri.Host}:15672/api/"),
            DefaultRequestHeaders =
            {
                Authorization = new AuthenticationHeaderValue(
                    scheme: "Basic",
                    parameter: Convert.ToBase64String(Encoding.ASCII.GetBytes(uri.UserInfo)))
            }
        };
        using (await client.DeleteAsync($"vhosts/{vhost}"))
        {
        }
        using (await client.PutAsync($"vhosts/{vhost}", null))
        {
        }
    }

    async Task SetupEndpoint(TestEndpoint testEndpoint, string name)
    {
        var jsonHandlers = new JsonHandlers();

        // add handlers for incoming messages
        testEndpoint.Builder.IncomingPipeline.Add(jsonHandlers.Deserializer);
        testEndpoint.Builder.IncomingPipeline.Add(testEndpoint.Handler);

        // add messages
        testEndpoint.Builder.Messages.Add(typeof(AlphaCommand));
        testEndpoint.Builder.Messages.Add(typeof(AlphaEvent));
        testEndpoint.Builder.Name = name;

        // add handlers for outgoing messages
        testEndpoint.Builder.OutgoingPipeline.Add(jsonHandlers.Serializer);

        // configure RabbitMQ transport
        testEndpoint.Builder.TransportFactory = testEndpoint.Config.Create;
        testEndpoint.Config.ConnectionString = $"{ConnectionString.TrimEnd('/')}/{Vhost.TrimStart('/')}";
        testEndpoint.Config.DeadLetterQueueName = $"{name}.dead.letters";
        testEndpoint.Config.Log = LoggerFactory.CreateLogger<RabbitMqTransport>();

        // create the bus instance
        testEndpoint.Bus = await testEndpoint.Builder.Build();
    }

    public async Task Start()
    {
        await Alpha.Bus.Start();
        await Beta.Bus.Start();
    }

    public async Task Stop()
    {
        await Alpha.Bus.Stop();
        await Beta.Bus.Stop();
    }
}