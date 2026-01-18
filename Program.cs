using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Numerics;
using System.Runtime;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using BenchmarkDotNet.Running;

[assembly: System.Runtime.Versioning.SupportedOSPlatform("windows")]

namespace ZtpProjekt
{
    class Program
    {
        static async Task Main(string[] args)
        {
            Console.ForegroundColor = ConsoleColor.Cyan;
            Console.WriteLine("Wybierz tryb pracy:");
            Console.WriteLine("1. Tryb Interaktywny (Wpisz parametry ręcznie)");
            Console.WriteLine("2. Tryb Zdalny (Nasłuchuj RabbitMQ)");
            Console.WriteLine("3. Tryb BenchmarkDotNet (Precyzyjny pomiar SIMD vs Scalar)"); // <-- NOWE
            Console.Write("Twój wybór [1]: ");

            var mode = Console.ReadLine();

            if (mode == "3")
            {
                // --- URUCHAMIANIE BENCHMARKDOTNET ---
                // To przejmuje kontrolę nad konsolą i wykonuje testy zdefiniowane w SimdBenchmarks.cs
                var summary = BenchmarkRunner.Run<SimdBenchmarks>();
                return; // Po zakończeniu benchmarka kończymy program
            }
            else if (mode == "2")
            {
                // --- TRYB RABBITMQ ---
                // Przekazujemy naszą funkcję statyczną jako delegat
                var wrapper = new RabbitMqWrapper(RunMixedBenchmark);
                await wrapper.StartListeningAsync("localhost", "ztp_test_queue");
            }
            else
            {

                while (true)
                {
                    Console.WriteLine("\n--- KONFIGURACJA TESTU ---");

                    // 1. Małe obiekty
                    Console.Write("Rozmiar MAŁEGO obiektu (bajtów) [Domyślnie 20480]: ");
                    string? sSizeInput = Console.ReadLine();
                    int smallSize = string.IsNullOrEmpty(sSizeInput) ? 20480 : int.Parse(sSizeInput);

                    // 2. Duże obiekty
                    Console.Write("Rozmiar DUŻEGO obiektu (bajtów) [Domyślnie 15728640 (15MB)]: ");
                    string? lSizeInput = Console.ReadLine();
                    int largeSize = string.IsNullOrEmpty(lSizeInput) ? 15728640 : int.Parse(lSizeInput);

                    // 3. Iteracje
                    Console.Write("Liczba iteracji (par obiektów) [Domyślnie 2000]: ");
                    string? countInput = Console.ReadLine();
                    int iterations = string.IsNullOrEmpty(countInput) ? 2000 : int.Parse(countInput);

                    // 4. SIMD
                    Console.Write("Użyć SIMD? (t/n): ");
                    string? useSimd = Console.ReadLine();

                    // 5. Wątki
                    int maxCores = Environment.ProcessorCount;
                    Console.Write($"Liczba wątków (Rdzenie: {maxCores}) [Domyślnie 1]: ");
                    string? threadsInput = Console.ReadLine();
                    int threads = string.IsNullOrEmpty(threadsInput) ? 1 : int.Parse(threadsInput);

                    // 6. Affinity
                    Console.Write("Włączyć Processor Affinity? (t/n) [Domyślnie 'n']: ");
                    string? affInput = Console.ReadLine();
                    bool useAffinity = !string.IsNullOrEmpty(affInput) && affInput.ToLower() == "n";

                    Console.ForegroundColor = ConsoleColor.Yellow;
                    Console.WriteLine("\n--- URUCHAMIAM TEST ---");
                    Console.ResetColor();

                    RunMixedBenchmark(smallSize, largeSize, iterations, useSimd, threads, useAffinity);

                    Console.WriteLine("\nNaciśnij dowolny klawisz, aby powtórzyć test...");
                    Console.ReadKey();
                }
            }
        }

        static void RunMixedBenchmark(int smallSize, int largeSize, int iterations, string? useSimd, int maxThreads, bool setAffinity)
        {
            // --- KROK 1: DIAGNOSTYKA KONFIGURACJI (.runtimeconfig.json) ---
            Console.WriteLine("\n[1. KONFIGURACJA RUNTIME (z pliku config)]");

            // Helper do pobierania wartości z AppContext (tam lądują ustawienia z runtimeconfig.json)
            // Jeśli wartości nie ma, zwraca "Domyślne"
            string GetConfigValue(string key)
            {
                var val = AppContext.GetData(key);
                return val != null ? val.ToString() : "[Domyślne]";
            }

            // Odczyt kluczowych parametrów GC
            Console.WriteLine($"-> System.GC.Server:          {GetConfigValue("System.GC.Server")}");
            Console.WriteLine($"-> System.GC.HeapHardLimit:   {GetConfigValue("System.GC.HeapHardLimit")}");
            Console.WriteLine($"-> System.GC.LOHThreshold:    {GetConfigValue("System.GC.LOHThreshold")}");
            Console.WriteLine($"-> System.GC.Concurrent:      {GetConfigValue("System.GC.Concurrent")}");
            Console.WriteLine($"-> System.GC.ConserveMemory:  {GetConfigValue("System.GC.ConserveMemory")}");

            // --- KROK 2: WERYFIKACJA EFEKTU (Czy ustawienia zadziałały?) ---
            var gcInfo = GC.GetGCMemoryInfo();
            Console.WriteLine("\n[2. AKTYWNY STAN GC (Efekt ustawień)]");

            // Sprawdzamy tryb Server/Workstation
            string mode = GCSettings.IsServerGC ? "Server GC (Wydajność)" : "Workstation GC (Responsywność)";
            Console.WriteLine($"-> Tryb pracy: {mode}");

            // Sprawdzamy limit pamięci (Jeśli HardLimit zadziałał, ta wartość będzie mu równa)
            double limitMb = gcInfo.TotalAvailableMemoryBytes / 1024.0 / 1024.0;
            Console.WriteLine($"-> Limit Pamięci (HardLimit): {limitMb:F2} MB");

            Console.WriteLine($"-> SIMD Aktywne: {Vector.IsHardwareAccelerated}");

            // --- KROK 3: START TESTU (Reszta kodu bez zmian) ---
            var persistentBag = new ConcurrentBag<object>();
            long totalAllocatedBytes = 0;
            Stopwatch sw = Stopwatch.StartNew();

            var parallelOptions = new ParallelOptions { MaxDegreeOfParallelism = maxThreads };

            try
            {
                Parallel.For(0, iterations, parallelOptions, (i) =>
                {
                    if (setAffinity && maxThreads == 1)
                        Process.GetCurrentProcess().ProcessorAffinity = (IntPtr)1;

                    // Alokacja SOH
                    byte[] smallObj = new byte[smallSize];
                    smallObj[0] = 0xFF;

                    // Alokacja LOH
                    byte[] largeObj = new byte[largeSize];
                    largeObj[0] = (byte)(i % 255);

                    // Obliczenia (CPU Stress)
                    if (useSimd == "t") TransformDataSimd(largeObj);
                    else TransformDataScalar(largeObj);

                    // Retencja
                    if (i % 5 == 0) persistentBag.Add(smallObj);
                    if (i % 20 == 0) persistentBag.Add(largeObj);

                    Interlocked.Add(ref totalAllocatedBytes, smallSize + largeSize);
                });
            }
            catch (OutOfMemoryException)
            {
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine("\n[CRITICAL] Out Of Memory! Przekroczono limit pamięci.");
                Console.ResetColor();
            }

            sw.Stop();

            // --- WYNIKI ---
            Console.WriteLine("\n[3. WYNIKI]");
            Console.WriteLine($"-> Czas: {sw.ElapsedMilliseconds} ms");
            Console.WriteLine($"-> Pamięć 'żywa' (RAM): {GC.GetTotalMemory(false) / 1024.0 / 1024.0:F2} MB");

            Console.WriteLine("\n[GC STATS]");
            Console.WriteLine($"-> Gen 0: {GC.CollectionCount(0)}");
            Console.WriteLine($"-> Gen 1: {GC.CollectionCount(1)}");
            Console.WriteLine($"-> Gen 2: {GC.CollectionCount(2)}");

            // Cleanup
            persistentBag.Clear();
            GC.Collect();
            GC.WaitForPendingFinalizers();

            if (setAffinity && maxThreads == 1)
                Process.GetCurrentProcess().ProcessorAffinity = (IntPtr)((1 << Environment.ProcessorCount) - 1);
        }

        static void TransformDataSimd(byte[] data)
        {
            int vecSize = Vector<byte>.Count;
            int iterationsPerPixel = 1; // Musi być tyle samo co w Scalar!

            // Stałe wektory
            var vXor = new Vector<byte>(0b10101010);
            var vThree = new Vector<byte>(3);

            int i = 0;
            // Główna pętla po danych (krok co wektor)
            for (; i <= data.Length - vecSize; i += vecSize)
            {
                var v = new Vector<byte>(data, i);

                // Wewnętrzna pętla obciążająca CPU
                for (int k = 0; k < iterationsPerPixel; k++)
                {
                    // Symulacja tych samych operacji co w Scalar, ale na wektorach

                    // 1. Dodanie licznika pętli (k) - tworzymy wektor z wartości 'k'
                    // Uwaga: rzutowanie k na byte, więc licznik się przekręci co 256, ale to ok dla stresu
                    var vK = new Vector<byte>((byte)k);

                    v = Vector.Add(v, vK);

                    // 2. Mnożenie przez 3 (Vector<byte> nie ma Multiply w starszych .NET, więc dodajemy)
                    var vTimes2 = Vector.Add(v, v);
                    v = Vector.Add(vTimes2, v);

                    // 3. XOR
                    v = Vector.Xor(v, vXor);

                    // 4. Bitwise Shift (niestety Vector nie ma prostego shift dla byte, 
                    // symulujemy to przez AND i OR dla uproszczenia obciążenia, ale żeby "zmęczyć" CPU)
                    var vShift1 = Vector.BitwiseAnd(v, new Vector<byte>(0xF0));
                    var vShift2 = Vector.BitwiseAnd(v, new Vector<byte>(0x0F));
                    v = Vector.Xor(vShift1, vShift2); // prosta zamiana

                    // 5. Odejmowanie
                    v = Vector.Subtract(v, vK);
                }

                v.CopyTo(data, i);
            }

            // Ogon (Scalar) - dla resztki danych
            for (; i < data.Length; i++)
            {
                byte val = data[i];
                for (int k = 0; k < iterationsPerPixel; k++)
                {
                    int temp = val;
                    temp = (temp + k) * 3;
                    temp = temp ^ 0b10101010;
                    temp = (temp >> 2) | (temp << 6);
                    temp = temp - k;
                    val = (byte)temp;
                }
                data[i] = val;
            }
        }

        static void TransformDataScalar(byte[] data)
        {
            // Liczba operacji na każdym pojedynczym pikselu
            // Zwiększaj to, jeśli test nadal jest za szybki (np. na 500)
            int iterationsPerPixel = 1;

            for (int i = 0; i < data.Length; i++)
            {
                byte val = data[i];

                // Wewnętrzna pętla obciążająca CPU (niezależna od RAM)
                for (int k = 0; k < iterationsPerPixel; k++)
                {
                    // Seria operacji bitowych i arytmetycznych
                    // Rzutujemy na int, żeby nie tracić danych przy przepełnieniu, a na końcu wracamy do byte
                    int temp = val;

                    temp = (temp + k) * 3;     // Mnożenie
                    temp = temp ^ 0b10101010;  // XOR
                    temp = (temp >> 2) | (temp << 6); // Przesunięcia bitowe (Shift/Rotate)
                    temp = temp - k;           // Odejmowanie

                    val = (byte)temp;
                }

                data[i] = val;
            }
        }
    }
}