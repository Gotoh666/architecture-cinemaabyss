using Yarp.ReverseProxy.Forwarder;

namespace proxy
{
    public class Program
    {
        public static void Main(string[] args)
        {
            var builder = WebApplication.CreateBuilder(args);

            var monolithUrl = Environment.GetEnvironmentVariable("MONOLITH_URL")!;
            var moviesUrl = Environment.GetEnvironmentVariable("MOVIES_SERVICE_URL")!;
            var eventsUrl = Environment.GetEnvironmentVariable("EVENTS_SERVICE_URL")!;
            var migrationPercentRaw = Environment.GetEnvironmentVariable("MOVIES_MIGRATION_PERCENT") ?? "0";
            var gradualMigration = bool.Parse(Environment.GetEnvironmentVariable("GRADUAL_MIGRATION") ?? "false");

            int.TryParse(migrationPercentRaw, out var migrationPercent);
            migrationPercent = Math.Clamp(migrationPercent, 0, 100);

            builder.Services.AddHttpForwarder();

            var app = builder.Build();
            var forwarder = app.Services.GetRequiredService<IHttpForwarder>();
            var httpClient = new HttpMessageInvoker(new SocketsHttpHandler { AllowAutoRedirect = false, UseCookies = false });

            var random = new Random();

            app.Map("/api/movies/{**catch-all}", async context =>
            {
                string target;

                if (!gradualMigration)
                {
                    target = monolithUrl;
                }
                else
                {
                    if (migrationPercent == 0)
                    {
                        target = monolithUrl;
                    }
                    else if (migrationPercent == 100)
                    {
                        target = moviesUrl;
                    }
                    else
                    {
                        target = random.Next(0, 100) < migrationPercent ? moviesUrl : monolithUrl;
                    }
                }

                var error = await forwarder.SendAsync(context, target, httpClient);
                if (error != ForwarderError.None)
                {
                    context.Response.StatusCode = 500;
                    await context.Response.WriteAsync($"Forwarding error: {error}");
                }
            });

            app.Map("/api/events/{**catch-all}", async context =>
            {
                await forwarder.SendAsync(context, eventsUrl, httpClient);
            });

            app.Map("/api/{**catch-all}", async context =>
            {
                await forwarder.SendAsync(context, monolithUrl, httpClient);
            });

            app.Map("/health", async context =>
            {
                await forwarder.SendAsync(context, monolithUrl, httpClient);
            });

            app.Run();
        }
    }
}
