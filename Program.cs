using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;

using BenchmarkDotNet.Configs;
using BenchmarkDotNet.Jobs;
using BenchmarkDotNet.Running;
using BenchmarkDotNet.Toolchains.InProcess.Emit;

namespace ZtpProjekt
{
    class Program
    {
        static ConcurrentBag<object> _workerGlobalBag = new ConcurrentBag<object>();

        static async Task Main(string[] args)
        {
            Console.WriteLine("1. Tryb Interaktywny (Lokalny - Benchmark ręczny)");
            Console.WriteLine("2. Tryb WORKER (Odbiorca - Przetwarza zadania)");
            Console.WriteLine("3. Tryb BENCHMARK (BenchmarkDotNet - Precyzyjny)");
            Console.WriteLine("4. Tryb MASTER (Nadawca - Zarządza klastrem)");
            Console.Write("\nWybór: ");

            var mode = Console.ReadLine();

            if (mode == "4")
            {
                Console.Write("IP RabbitMQ [Enter=localhost]: ");
                string? host = Console.ReadLine();
                if (string.IsNullOrWhiteSpace(host)) host = "localhost";

                Console.Write("Liczba paczek (Workers) [np. 20]: ");
                int chunks = int.Parse(Console.ReadLine() ?? "20");

                Console.Write("Łączna liczba iteracji [np. 50000]: ");
                int totalIter = int.Parse(Console.ReadLine() ?? "50000");

                Console.Write("Rozmiar MAŁEGO obiektu (bajtów) [20480]: ");
                string? sInput = Console.ReadLine();
                int smallSize = string.IsNullOrEmpty(sInput) ? 20480 : int.Parse(sInput);

                Console.Write("Rozmiar DUŻEGO obiektu (bajtów) [15MB]: ");
                string? lInput = Console.ReadLine();
                int largeSize = string.IsNullOrEmpty(lInput) ? 15728640 : int.Parse(lInput);

                Console.Write("Użyć SIMD? (t/n): ");
                bool useSimd = Console.ReadLine()?.ToLower() == "t";

                Console.Write("Włączyć Affinity? (t/n): ");
                bool useAffinity = Console.ReadLine()?.ToLower() == "t";

                var wrapper = new RabbitMqWrapper(null);
                await wrapper.SendWorkChunksAndMonitorAsync(host, "ztp_work_queue", chunks, totalIter, smallSize, largeSize, useSimd, useAffinity);
            }
            else if (mode == "2")
            {
                Console.Write("IP RabbitMQ [Enter=localhost]: ");
                string? host = Console.ReadLine();
                if (string.IsNullOrWhiteSpace(host)) host = "localhost";

                Func<WorkChunk, long> doWork = (chunk) =>
                {
                    if (chunk.UseAffinity)
                    {
                        try
                        {
                            Process.GetCurrentProcess().ProcessorAffinity = (IntPtr)((1L << Environment.ProcessorCount) - 1);
                        }
                        catch { }
                    }

                    // 1. Alokacja
                    byte[] smallObj = new byte[chunk.SmallSize];
                    byte[] largeObj = new byte[chunk.LargeSize];
                    new Random().NextBytes(largeObj);

                    var sw = Stopwatch.StartNew();

                    for (int i = 0; i < chunk.Iterations; i++)
                    {
                        if (chunk.UseSimd) TransformDataSimd(largeObj);
                        else TransformDataScalar(largeObj);

                        if (i % 100 == 0) _workerGlobalBag.Add(new byte[100]);
                    }

                    sw.Stop();
                    return sw.ElapsedMilliseconds;
                };

                var wrapper = new RabbitMqWrapper(doWork);
                await wrapper.StartWorkerAsync(host, "ztp_work_queue");
            }
            else if (mode == "3")
            {
                Console.WriteLine("--- URUCHAMIAM BENCHMARKDOTNET (In-Process) ---");

                var config = ManualConfig.Create(DefaultConfig.Instance)
                    .AddJob(Job.ShortRun
                    .WithToolchain(InProcessEmitToolchain.Instance));

                BenchmarkRunner.Run<SimdBenchmarks>(config);
            }
            else
            {
                Console.WriteLine("Uruchamianie testu lokalnego...");
                RunMixedBenchmark(20480, 1024 * 1024, 5000, "t", 4, true);
            }
        }

        public static void TransformDataSimd(byte[] data)
        {
            int vecSize = Vector<byte>.Count;
            var vOne = new Vector<byte>(1);

            int i = 0;
            for (; i <= data.Length - vecSize; i += vecSize)
            {
                var v = new Vector<byte>(data, i);
                v = Vector.Add(v, vOne);
                v.CopyTo(data, i);
            }
            for (; i < data.Length; i++)
            {
                data[i]++;
            }
        }

        public static void TransformDataScalar(byte[] data)
        {
            for (int i = 0; i < data.Length; i++)
            {
                data[i]++;
            }
        }
        static void RunMixedBenchmark(int smallSize, int largeSize, int iterations,
        string? useSimd, int maxThreads, bool setAffinity)
        {
            Console.WriteLine($"Start Mixed Benchmark. Threads: {maxThreads}, Affinity: {setAffinity}");

            long mask = (1L << Environment.ProcessorCount) - 1;
            if (setAffinity && maxThreads < Environment.ProcessorCount)
            {
                mask = (1L << maxThreads) - 1;
            }

            var options = new ParallelOptions { MaxDegreeOfParallelism = maxThreads };

            var sw = Stopwatch.StartNew();

            Parallel.For(0, iterations, options, (i) =>
            {
                if (setAffinity)
                {
                    try
                    {
                        Process.GetCurrentProcess().ProcessorAffinity = (IntPtr)mask;
                    }
                    catch { }
                }

                byte[] data = new byte[largeSize];
                if (useSimd == "t") TransformDataSimd(data);
                else TransformDataScalar(data);
            });

            sw.Stop();
            Console.WriteLine($"Czas lokalny: {sw.ElapsedMilliseconds} ms");
        }
    }
}