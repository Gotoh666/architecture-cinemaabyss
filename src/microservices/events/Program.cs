using Microsoft.Extensions.DependencyInjection;
using System;
using static Confluent.Kafka.ConfigPropertyNames;

namespace events
{
    public class Program
    {
        public static void Main(string[] args)
        {
            var builder = WebApplication.CreateBuilder(args);

            var kafkaUrl = Environment.GetEnvironmentVariable("KAFKA_BROKERS")!;

            builder.Services.AddSingleton<KafkaProducer>();
            builder.Services.AddHostedService<KafkaEventsConsumer>();

            var app = builder.Build();

            app.MapGet("/api/events/health", () =>
            {
                return Results.Ok(new { status = true });
            });

            app.MapPost("/api/events/movie",async (MovieEvent request, KafkaProducer producer) =>
            {
                if (request.Movie_id <= 0 || string.IsNullOrWhiteSpace(request.Title) || string.IsNullOrWhiteSpace(request.Action))
                    return Results.BadRequest(new ErrorResponse("Invalid movie event"));

                var ev = new Event
                {
                    Id = $"movie-{request.Movie_id}-{request.Action}",
                    Type = "movie",
                    Timestamp = DateTime.UtcNow,
                    Payload = request
                };

                var result = await producer.ProduceAsync("movie-events", ev);

                var response = new EventResponse
                {
                    Status = "success",
                    Partition = result.Partition.Value,
                    Offset = result.Offset.Value,
                    Event = ev
                };

                return Results.Created("", response);
            });

            app.MapPost("/api/events/user", async (UserEvent request, KafkaProducer producer) =>
            {
                if (request.User_id <= 0 || string.IsNullOrWhiteSpace(request.Action))
                    return Results.BadRequest(new ErrorResponse("Invalid user event"));

                var ev = new Event
                {
                    Id = $"user-{request.User_id}-{request.Action}",
                    Type = "user",
                    Timestamp = request.Timestamp,
                    Payload = request
                };

                var result = await producer.ProduceAsync("user-events", ev);

                var response = new EventResponse
                {
                    Status = "success",
                    Partition = result.Partition.Value,
                    Offset = result.Offset.Value,
                    Event = ev
                };

                return Results.Created("", response);
            });

            app.MapPost("/api/events/payment", async (PaymentEvent request, KafkaProducer producer) =>
            {
                if (request.Payment_id <= 0 || request.User_id <= 0)
                    return Results.BadRequest(new ErrorResponse("Invalid payment event"));

                var ev = new Event
                {
                    Id = $"payment-{request.Payment_id}",
                    Type = "payment",
                    Timestamp = request.Timestamp,
                    Payload = request
                };

                var result = await producer.ProduceAsync("payment-events", ev);

                var response = new EventResponse
                {
                    Status = "success",
                    Partition = result.Partition.Value,
                    Offset = result.Offset.Value,
                    Event = ev
                };

                return Results.Created("", response);
            });

            app.Run();
        }
    }

    public record MovieEvent
    {
        public int Movie_id { get; init; }
        public string Title { get; init; } = default!;
        public string Action { get; init; } = default!;
        public int? User_id { get; init; }
        public float? Rating { get; init; }
        public List<string>? Genres { get; init; }
        public string? Description { get; init; }
    }

    public record UserEvent
    {
        public int User_id { get; init; }
        public string Action { get; init; } = default!;
        public DateTime Timestamp { get; init; }

        public string? Username { get; init; }
        public string? Email { get; init; }
    }

    public record PaymentEvent
    {
        public int Payment_id { get; init; }
        public int User_id { get; init; }
        public float Amount { get; init; }
        public string Status { get; init; } = default!;
        public DateTime Timestamp { get; init; }

        public string? Method_type { get; init; }
    }

    public record Event
    {
        public string Id { get; init; } = default!;
        public string Type { get; init; } = default!;
        public DateTime Timestamp { get; init; }
        public object Payload { get; init; } = default!;
    }

    public record EventResponse
    {
        public string Status { get; init; } = "success";
        public int Partition { get; init; }
        public long Offset { get; init; }
        public Event Event { get; init; } = default!;
    }

    public record ErrorResponse(string Error);
}
