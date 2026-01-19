using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using System;
using Newtonsoft.Json; // Wymagany pakiet: Newtonsoft.Json
using System.Threading.Tasks;
using System.Collections.Concurrent;
using System.Linq;
using System.Diagnostics;

namespace ZtpProjekt
{
    public class WorkChunk
    {
        public Guid JobId { get; set; }
        public int ChunkId { get; set; }

        public int Iterations { get; set; }
        public int SmallSize { get; set; }
        public int LargeSize { get; set; }
        public bool UseSimd { get; set; }
        public bool UseAffinity { get; set; }

        public string? ReplyToQueue { get; set; }
    }

    public class WorkResult
    {
        public int ChunkId { get; set; }
        public long DurationMs { get; set; }
        public string WorkerHost { get; set; } = "Unknown";
    }

    public class RabbitMqWrapper
    {

        private readonly Func<WorkChunk, long>? _workerAction;

        public RabbitMqWrapper(Func<WorkChunk, long>? workerAction)
        {
            _workerAction = workerAction;
        }

        public async Task SendWorkChunksAndMonitorAsync(
            string hostName,
            string workQueueName,
            int numberOfChunks,
            int totalIterations,
            int smallSize,
            int largeSize,
            bool useSimd,
            bool useAffinity)
        {
            var factory = new ConnectionFactory { HostName = hostName };

            await using var connection = await factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();

            await channel.QueueDeclareAsync(queue: workQueueName, durable: false, exclusive: false, autoDelete: false, arguments: null);

            string replyQueueName = $"results_{Guid.NewGuid()}";
            await channel.QueueDeclareAsync(queue: replyQueueName, durable: false, exclusive: false, autoDelete: true, arguments: null);

            var jobId = Guid.NewGuid();
            if (numberOfChunks <= 0) numberOfChunks = 1;
            int iterPerChunk = totalIterations / numberOfChunks;

            Console.WriteLine($"[MASTER] Generuję {numberOfChunks} zadań po {iterPerChunk} iteracji.");
            Console.WriteLine($"[MASTER] Oczekiwanie na wyniki w kolejce: {replyQueueName}");

            var results = new ConcurrentBag<WorkResult>();
            var tcs = new TaskCompletionSource<bool>();
            int receivedCount = 0;

            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += async (model, ea) =>
            {
                var body = ea.Body.ToArray();
                var json = Encoding.UTF8.GetString(body);
                var result = JsonConvert.DeserializeObject<WorkResult>(json);

                if (result != null)
                {
                    results.Add(result);
                    int current = System.Threading.Interlocked.Increment(ref receivedCount);

                    Console.Write($"\r[MASTER] Postęp: {current}/{numberOfChunks} | Ostatni: {result.WorkerHost} ({result.DurationMs}ms)   ");

                    if (current >= numberOfChunks)
                    {
                        tcs.TrySetResult(true);
                    }
                }
                await Task.CompletedTask;
            };

            await channel.BasicConsumeAsync(queue: replyQueueName, autoAck: true, consumer: consumer);

            Console.WriteLine("\n[MASTER] Start wysyłania...");
            var stopwatch = Stopwatch.StartNew();

            for (int i = 0; i < numberOfChunks; i++)
            {
                var chunk = new WorkChunk
                {
                    JobId = jobId,
                    ChunkId = i + 1,
                    Iterations = iterPerChunk,
                    SmallSize = smallSize,
                    LargeSize = largeSize,
                    UseSimd = useSimd,
                    UseAffinity = useAffinity,
                    ReplyToQueue = replyQueueName
                };

                string json = JsonConvert.SerializeObject(chunk);
                await channel.BasicPublishAsync(exchange: "", routingKey: workQueueName, body: Encoding.UTF8.GetBytes(json));
            }

            Console.WriteLine($"[MASTER] Wysłano {numberOfChunks} zadań. Czekam na Workery...");
            await tcs.Task;
            stopwatch.Stop();

            PrintSummary(results, stopwatch.Elapsed);

            await channel.QueueDeleteAsync(replyQueueName);
        }

        private void PrintSummary(ConcurrentBag<WorkResult> results, TimeSpan totalTime)
        {
            Console.WriteLine("\n\n" + new string('=', 40));
            Console.WriteLine("           PODSUMOWANIE           ");
            Console.WriteLine(new string('=', 40));
            Console.WriteLine($"Całkowity czas (Wall-Clock): {totalTime.TotalSeconds:F2} s");
            Console.WriteLine($"Liczba paczek: {results.Count}");

            long totalCpuTimeMs = results.Sum(r => r.DurationMs);
            Console.WriteLine($"Suma czasu CPU (Wszystkie workery): {totalCpuTimeMs / 1000.0:F2} s");

            if (totalTime.TotalMilliseconds > 0)
            {
                double speedup = (double)totalCpuTimeMs / totalTime.TotalMilliseconds;
                Console.WriteLine($"Przyśpieszenie (Speedup): {speedup:F2}x");
            }
            Console.WriteLine(new string('=', 40));
        }

        public async Task StartWorkerAsync(string hostName, string queueName)
        {
            var factory = new ConnectionFactory { HostName = hostName };

            var connection = await factory.CreateConnectionAsync();
            var channel = await connection.CreateChannelAsync();

            await channel.QueueDeclareAsync(queue: queueName, durable: false, exclusive: false, autoDelete: false, arguments: null);

            await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false);

            string myHostName = System.Net.Dns.GetHostName();
            Console.ForegroundColor = ConsoleColor.Green;
            Console.WriteLine($"[*] WORKER GOTOWY. Host: {myHostName}");
            Console.WriteLine($"[*] Polaczono z {hostName}. Czekam na zadania w '{queueName}'...");
            Console.ResetColor();

            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += async (model, ea) =>
            {
                try
                {
                    var body = ea.Body.ToArray();
                    var message = Encoding.UTF8.GetString(body);
                    var chunk = JsonConvert.DeserializeObject<WorkChunk>(message);

                    if (chunk != null && _workerAction != null)
                    {
                        Console.WriteLine($"[WORKER] Przetwarzam paczkę #{chunk.ChunkId} (Job: {chunk.JobId})...");

                        long duration = _workerAction(chunk);
                        if (!string.IsNullOrEmpty(chunk.ReplyToQueue))
                        {
                            var result = new WorkResult
                            {
                                ChunkId = chunk.ChunkId,
                                DurationMs = duration,
                                WorkerHost = myHostName
                            };

                            var replyJson = JsonConvert.SerializeObject(result);
                            await channel.BasicPublishAsync(exchange: "", routingKey: chunk.ReplyToQueue, body: Encoding.UTF8.GetBytes(replyJson));
                            Console.WriteLine($"[WORKER] -> Wysłano raport ({duration}ms)");
                        }
                    }

                    await channel.BasicAckAsync(deliveryTag: ea.DeliveryTag, multiple: false);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[BŁĄD WORKERA] {ex.Message}");
                }
            };

            await channel.BasicConsumeAsync(queue: queueName, autoAck: false, consumer: consumer);

            Console.WriteLine("Naciśnij [Enter], aby zamknąć Workera.");
            Console.ReadLine();

            await channel.CloseAsync();
            await connection.CloseAsync();
        }
    }
}