using BenchmarkDotNet.Attributes;
using System.Numerics;
using System.Diagnostics;
using System.Threading.Tasks;
using System;
using System.Collections.Concurrent;

namespace ZtpProjekt
{
    [MemoryDiagnoser] // Monitorowanie pamięci
    public class SimdBenchmarks
    {
        private byte[] _data;

        // --- PARAMETRY (BenchmarkDotNet uruchomi każdą kombinację!) ---

        // 1. Rozmiary danych (Mały vs Duży)
        [Params(20480, 15_728_640)]
        public int Size;

        // 2. Liczba wątków do przetestowania (np. 1 wątek vs 4 wątki vs Max)
        // Benchmark wykona testy dla 1, 4 i liczby rdzeni procesora
        [Params(1, 4, 8)]
        public int Threads;

        // 3. Czy wymuszać Affinity (Przypięcie do rdzeni)?
        [Params(false, true)]
        public bool UseAffinity;

        // --- SETUP ---

        [GlobalSetup]
        public void Setup()
        {
            // Alokacja pamięci przed testem
            _data = new byte[Size];
            new Random(42).NextBytes(_data);

            // KONFIGURACJA AFFINITY
            // Ustawiamy to w Setupie, aby narzut systemowy zmiany affinity 
            // nie był wliczany do czasu trwania benchmarka!
            if (UseAffinity)
            {
                // Przypięcie do pierwszych N rdzeni (zgodnie z liczbą Threads)
                long mask = (1L << Threads) - 1;
                Process.GetCurrentProcess().ProcessorAffinity = (IntPtr)mask;
            }
            else
            {
                // Reset (użycie wszystkich rdzeni)
                long mask = (1L << Environment.ProcessorCount) - 1;
                Process.GetCurrentProcess().ProcessorAffinity = (IntPtr)mask;
            }
        }

        // --- TESTY ---

        [Benchmark(Baseline = true)]
        public void Scalar_Parallel()
        {
            // Używamy ParallelOptions, aby Benchmark respektował parametr Threads
            var options = new ParallelOptions { MaxDegreeOfParallelism = Threads };

            // Musimy podzielić pracę, bo Parallel.For sam w sobie wymaga zakresu
            // Tutaj symulujemy pracę na tablicy w kawałkach (chunking)
            // Uwaga: Dla uproszczenia w benchmarku często testuje się samą metodę,
            // ale jeśli chcesz testować skalowanie wątków, musisz użyć Parallel:

            int chunkSize = _data.Length / Threads;

            Parallel.For(0, Threads, options, t =>
            {
                int start = t * chunkSize;
                int end = (t == Threads - 1) ? _data.Length : start + chunkSize;

                // Wywołanie logiki skalarnej na fragmencie tablicy
                TransformRangeScalar(_data, start, end);
            });
        }

        [Benchmark]
        public void Simd_Parallel()
        {
            var options = new ParallelOptions { MaxDegreeOfParallelism = Threads };
            int chunkSize = _data.Length / Threads;

            Parallel.For(0, Threads, options, t =>
            {
                int start = t * chunkSize;
                int end = (t == Threads - 1) ? _data.Length : start + chunkSize;

                // Wywołanie logiki SIMD na fragmencie tablicy
                TransformRangeSimd(_data, start, end);
            });
        }

        // --- LOGIKA OBLICZENIOWA (Przystosowana do zakresów) ---

        private void TransformRangeScalar(byte[] data, int start, int end)
        {
            int iterationsPerPixel = 10; // Zwiększone obciążenie dla widoczności efektu wątków
            for (int i = start; i < end; i++)
            {
                byte val = data[i];
                for (int k = 0; k < iterationsPerPixel; k++)
                {
                    int temp = val;
                    temp = (temp + k) * 3;
                    temp = temp ^ 0b10101010;
                    val = (byte)temp;
                }
                data[i] = val;
            }
        }

        private void TransformRangeSimd(byte[] data, int start, int end)
        {
            int vecSize = Vector<byte>.Count;
            int iterationsPerPixel = 10;
            var vXor = new Vector<byte>(0b10101010);

            int i = start;
            // Pętla wektorowa do granicy bezpiecznej
            for (; i <= end - vecSize; i += vecSize)
            {
                var v = new Vector<byte>(data, i);
                for (int k = 0; k < iterationsPerPixel; k++)
                {
                    var vK = new Vector<byte>((byte)k);
                    v = Vector.Add(v, vK);
                    var vTimes2 = Vector.Add(v, v);
                    v = Vector.Add(vTimes2, v);
                    v = Vector.Xor(v, vXor);
                }
                v.CopyTo(data, i);
            }

            // Dokończenie skalarnie (reszta z dzielenia)
            for (; i < end; i++)
            {
                byte val = data[i];
                for (int k = 0; k < iterationsPerPixel; k++)
                {
                    int temp = val;
                    temp = (temp + k) * 3;
                    temp = temp ^ 0b10101010;
                    val = (byte)temp;
                }
                data[i] = val;
            }
        }
    }
}