using BenchmarkDotNet.Attributes;
using System.Numerics;
using System.Diagnostics;
using System.Threading.Tasks;
using System;
using System.Collections.Concurrent;

namespace ZtpProjekt
{
    [MemoryDiagnoser]
    public class SimdBenchmarks
    {
        private byte[] _data;

        [Params(20480, 15_728_640)]
        public int Size;

        [Params(1, 4, 8)]
        public int Threads;

        [Params(false, true)]
        public bool UseAffinity;


        [GlobalSetup]
        public void Setup()
        {
            _data = new byte[Size];
            new Random(42).NextBytes(_data);

            long mask;

            if (UseAffinity)
            {
                mask = (1L << Threads) - 1;
            }
            else
            {
                mask = (1L << Environment.ProcessorCount) - 1;
            }

            try // Na linuxie może nie działać
            {
                Process.GetCurrentProcess().ProcessorAffinity = (IntPtr)mask;
            }
            catch (PlatformNotSupportedException)
            {
                Console.WriteLine($"[OSTRZEŻENIE] Nie można ustawić Affinity na tej platformie.");
            }
            catch (Exception ex)
            {
                Console.WriteLine($"[BŁĄD] Błąd ustawiania Affinity: {ex.Message}");
            }
        }


        [Benchmark(Baseline = true)]
        public void Scalar_Parallel()
        {
            var options = new ParallelOptions { MaxDegreeOfParallelism = Threads };


            int chunkSize = _data.Length / Threads;

            Parallel.For(0, Threads, options, t =>
            {
                int start = t * chunkSize;
                int end = (t == Threads - 1) ? _data.Length : start + chunkSize;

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

                TransformRangeSimd(_data, start, end);
            });
        }


        private void TransformRangeScalar(byte[] data, int start, int end)
        {
            int iterationsPerPixel = 10;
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