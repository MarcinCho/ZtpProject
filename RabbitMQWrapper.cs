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
    // ==========================================
    // KLASY DANYCH (MOGĄ BYĆ W TYM SAMYM PLIKU)
    // ==========================================

    /// <summary>
    /// Paczka z zadaniem wysyłana od Mastera do Workera.
    /// </summary>
    public class WorkChunk
    {
        public Guid JobId { get; set; }
        public int ChunkId { get; set; }

        // Parametry testu
        public int Iterations { get; set; }
        public int SmallSize { get; set; }
        public int LargeSize { get; set; }
        public bool UseSimd { get; set; }
        public bool UseAffinity { get; set; }

        // Gdzie Worker ma odesłać raport (nazwa kolejki zwrotnej)
        public string? ReplyToQueue { get; set; }
    }

    /// <summary>
    /// Raport wysyłany od Workera do Mastera po zakończeniu pracy.
    /// </summary>
    public class WorkResult
    {
        public int ChunkId { get; set; }
        public long DurationMs { get; set; } // Czas wykonania obliczeń
        public string WorkerHost { get; set; } = "Unknown"; // Nazwa maszyny workera
    }

    // ==========================================
    // GŁÓWNA KLASA WRAPPERA RABBITMQ
    // ==========================================

    public class RabbitMqWrapper
    {
        // Funkcja, którą Worker wykona po otrzymaniu paczki.
        // Przyjmuje WorkChunk, zwraca czas wykonania (long) w ms.
        private readonly Func<WorkChunk, long>? _workerAction;

        public RabbitMqWrapper(Func<WorkChunk, long>? workerAction)
        {
            _workerAction = workerAction;
        }

        // ---------------------------------------------------------
        // LOGIKA MASTERA (NADAWCA + MONITORING)
        // ---------------------------------------------------------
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

            // Master używa 'await using', bo po zakończeniu funkcji zamykamy połączenie
            await using var connection = await factory.CreateConnectionAsync();
            await using var channel = await connection.CreateChannelAsync();

            // 1. Deklaracja głównej kolejki zadań
            await channel.QueueDeclareAsync(queue: workQueueName, durable: false, exclusive: false, autoDelete: false, arguments: null);

            // 2. Deklaracja tymczasowej kolejki na wyniki (unikalna nazwa)
            string replyQueueName = $"results_{Guid.NewGuid()}";
            await channel.QueueDeclareAsync(queue: replyQueueName, durable: false, exclusive: false, autoDelete: true, arguments: null);

            var jobId = Guid.NewGuid();
            if (numberOfChunks <= 0) numberOfChunks = 1;
            int iterPerChunk = totalIterations / numberOfChunks;

            Console.WriteLine($"[MASTER] Generuję {numberOfChunks} zadań po {iterPerChunk} iteracji.");
            Console.WriteLine($"[MASTER] Oczekiwanie na wyniki w kolejce: {replyQueueName}");

            // --- PRZYGOTOWANIE ODBIORU WYNIKÓW ---
            var results = new ConcurrentBag<WorkResult>();
            var tcs = new TaskCompletionSource<bool>(); // To pozwoli nam czekać na koniec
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

                    // Aktualizacja paska postępu w tej samej linii
                    Console.Write($"\r[MASTER] Postęp: {current}/{numberOfChunks} | Ostatni: {result.WorkerHost} ({result.DurationMs}ms)   ");

                    if (current >= numberOfChunks)
                    {
                        tcs.TrySetResult(true); // Odblokuj Mastera, mamy komplet
                    }
                }
                await Task.CompletedTask;
            };

            // Uruchom nasłuchiwanie na kolejce wyników
            await channel.BasicConsumeAsync(queue: replyQueueName, autoAck: true, consumer: consumer);

            // --- WYSYŁANIE ZADAŃ ---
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
                    ReplyToQueue = replyQueueName // <--- Mówimy workerowi gdzie odpisać
                };

                string json = JsonConvert.SerializeObject(chunk);
                await channel.BasicPublishAsync(exchange: "", routingKey: workQueueName, body: Encoding.UTF8.GetBytes(json));
            }

            Console.WriteLine($"[MASTER] Wysłano {numberOfChunks} zadań. Czekam na Workery...");

            // --- OCZEKIWANIE NA KONIEC ---
            await tcs.Task; // Czeka aż consumer zbierze wszystkie odpowiedzi
            stopwatch.Stop();

            // --- PODSUMOWANIE ---
            PrintSummary(results, stopwatch.Elapsed);

            // Sprzątanie: usuwamy tymczasową kolejkę wyników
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

        // ---------------------------------------------------------
        // LOGIKA WORKERA (ODBIORCA + WYKONAWCA)
        // ---------------------------------------------------------
        public async Task StartWorkerAsync(string hostName, string queueName)
        {
            var factory = new ConnectionFactory { HostName = hostName };

            // Worker NIE używa 'using' dla connection, bo musi działać w tle po wyjściu z tej metody
            var connection = await factory.CreateConnectionAsync();
            var channel = await connection.CreateChannelAsync();

            await channel.QueueDeclareAsync(queue: queueName, durable: false, exclusive: false, autoDelete: false, arguments: null);

            // QoS: Pobieraj tylko 1 zadanie na raz, żeby rozkład pracy był sprawiedliwy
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

                        // WYKONANIE PRACY (zdefiniowanej w Program.cs)
                        long duration = _workerAction(chunk);

                        // ODSYŁANIE WYNIKU (jeśli Master podał kolejkę zwrotną)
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

                    // Potwierdzenie wykonania (zadanie znika z kolejki roboczej)
                    await channel.BasicAckAsync(deliveryTag: ea.DeliveryTag, multiple: false);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[BŁĄD WORKERA] {ex.Message}");
                    // Opcjonalnie: BasicNack w razie błędu, żeby zadanie trafiło do kogoś innego
                }
            };

            await channel.BasicConsumeAsync(queue: queueName, autoAck: false, consumer: consumer);

            Console.WriteLine("Naciśnij [Enter], aby zamknąć Workera.");
            Console.ReadLine();

            // Sprzątanie przy zamykaniu
            await channel.CloseAsync();
            await connection.CloseAsync();
        }
    }
}