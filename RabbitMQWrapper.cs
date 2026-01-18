using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;
using Newtonsoft.Json;
using System;
using System.Threading.Tasks;

namespace ZtpProjekt
{
    public class BenchmarkCommand
    {
        public int SmallSize { get; set; } = 1024;
        public int LargeSize { get; set; } = 262144;
        public int Iterations { get; set; } = 5000;
        public string UseSimd { get; set; } = "t";
        public int Threads { get; set; } = 4;
        public bool UseAffinity { get; set; } = false;
    }

    public class RabbitMqWrapper
    {
        // Delegat do Twojej funkcji testowej (pozostaje bez zmian)
        private readonly Action<int, int, int, string, int, bool> _testAction;

        public RabbitMqWrapper(Action<int, int, int, string, int, bool> testAction)
        {
            _testAction = testAction;
        }

        // Metoda musi być teraz ASYNC TASK
        public async Task StartListeningAsync(string hostname = "localhost", string queueName = "ztp_test_queue")
        {
            var factory = new ConnectionFactory { HostName = hostname };

            try
            {
                // Wersja 7.0: Połączenie i Kanał są asynchroniczne
                await using var connection = await factory.CreateConnectionAsync();
                await using var channel = await connection.CreateChannelAsync();

                // Deklaracja kolejki (Async)
                await channel.QueueDeclareAsync(
                    queue: queueName,
                    durable: false,
                    exclusive: false,
                    autoDelete: false,
                    arguments: null);

                Console.ForegroundColor = ConsoleColor.Green;
                Console.WriteLine($"[*] Oczekiwanie na rozkazy z RabbitMQ v7 (kolejka: {queueName})...");
                Console.WriteLine("    Aby wyjść, naciśnij Ctrl+C.");
                Console.ResetColor();

                // Wersja 7.0: Używamy AsyncEventingBasicConsumer
                var consumer = new AsyncEventingBasicConsumer(channel);

                // Obsługa zdarzenia ReceivedAsync
                consumer.ReceivedAsync += async (model, ea) =>
                {
                    try
                    {
                        // W wersji 7.0 Body to ReadOnlyMemory<byte>, zamieniamy na tablicę
                        var body = ea.Body.ToArray();
                        var message = Encoding.UTF8.GetString(body);

                        Console.WriteLine($"\n[RABBIT] Otrzymano rozkaz: {message}");

                        var cmd = JsonConvert.DeserializeObject<BenchmarkCommand>(message);

                        if (cmd != null)
                        {
                            Console.WriteLine("[RABBIT] Uruchamianie testu...");

                            // Uruchamiamy test w oddzielnym Tasku, żeby nie blokować wątku konsumenta RabbitMQ
                            // To ważne w programowaniu asynchronicznym
                            await Task.Run(() =>
                            {
                                _testAction(
                                    cmd.SmallSize,
                                    cmd.LargeSize,
                                    cmd.Iterations,
                                    cmd.UseSimd,
                                    cmd.Threads,
                                    cmd.UseAffinity
                                );
                            });

                            Console.WriteLine("[RABBIT] Test zakończony. Czekam na kolejne...");
                        }
                    }
                    catch (Exception ex)
                    {
                        Console.WriteLine($"[RABBIT BŁĄD] {ex.Message}");
                    }
                };

                // Rozpoczęcie konsumpcji (Async)
                await channel.BasicConsumeAsync(queue: queueName, autoAck: true, consumer: consumer);

                // Blokada, żeby program się nie zamknął (Console.ReadLine w async działa ok)
                Console.WriteLine("Wciśnij Enter, aby zakończyć...");
                Console.ReadLine();
            }
            catch (Exception ex)
            {
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine($"[BŁĄD RABBITMQ] Nie można połączyć: {ex.Message}");
                Console.WriteLine("Upewnij się, że masz Dockera i RabbitMQ.");
                Console.ResetColor();
                Console.ReadLine();
            }
        }
    }
}