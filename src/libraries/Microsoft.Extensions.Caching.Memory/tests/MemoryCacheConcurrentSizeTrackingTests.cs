// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace Microsoft.Extensions.Caching.Memory
{
    public class MemoryCacheConcurrentSizeTrackingTests
    {
        // Regression test for the size-tracking double-decrement that drives _cacheSize negative and
        // permanently latches a size-limited cache into rejecting all inserts. Many threads
        // concurrently Set (replace), Get, and Remove a small set of string keys with short
        // expirations under a generous SizeLimit. The working set is a tiny fraction of the limit, so
        // no legitimate capacity rejection can occur. After the storm the tracked size must not be
        // negative and the cache must still retain fresh, non-expiring entries.
        //
        // The workers are LongRunning tasks, which the default scheduler backs with dedicated threads
        // rather than the shared ThreadPool. This prevents the storm from starving timing-sensitive
        // post-eviction callbacks in sibling tests. It runs as OuterLoop because it is a long-running
        // stress test, and ConditionalFact skips platforms without real thread support (e.g. browser/wasm).
        [ConditionalFact(typeof(PlatformDetection), nameof(PlatformDetection.IsMultithreadingSupported))]
        [OuterLoop]
        public void ConcurrentSetReplaceAndRemove_DoesNotDriftSizeNegative_NorLatch()
        {
            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = 200L * 1024 * 1024, // far larger than the working set below
                TrackStatistics = true
            });

            const int KeyCount = 16;
            const int ValueSize = 4096;
            const int IterationsPerThread = 200_000;
            const int SampleMask = 1023; // sample CurrentEstimatedSize roughly every 1024 iterations
            byte[] payload = new byte[ValueSize];
            int threadCount = Math.Min(Math.Max(4, Environment.ProcessorCount), 16);

            long observedMinSize = 0;

            Task[] workers = new Task[threadCount];
            for (int t = 0; t < threadCount; t++)
            {
                int seed = t + 1;
                workers[t] = Task.Factory.StartNew(
                    () =>
                    {
                        Random rnd = new(seed);
                        for (int i = 0; i < IterationsPerThread; i++)
                        {
                            string key = "k" + rnd.Next(KeyCount);
                            int roll = rnd.Next(100);
                            if (roll < 65)
                            {
                                using ICacheEntry entry = cache.CreateEntry(key);
                                entry.AbsoluteExpirationRelativeToNow = TimeSpan.FromMilliseconds(15);
                                entry.Size = ValueSize;
                                entry.Value = payload;
                            }
                            else if (roll < 85)
                            {
                                cache.TryGetValue(key, out _);
                            }
                            else
                            {
                                cache.Remove(key);
                            }

                            if ((i & SampleMask) == 0)
                            {
                                long? size = cache.GetCurrentStatistics()?.CurrentEstimatedSize;
                                if (size.HasValue && size.Value < Interlocked.Read(ref observedMinSize))
                                {
                                    Interlocked.Exchange(ref observedMinSize, size.Value);
                                }
                            }
                        }
                    },
                    CancellationToken.None,
                    TaskCreationOptions.LongRunning,
                    TaskScheduler.Default);
            }

            Task.WaitAll(workers);

            // Drain the working set so the cache is logically empty.
            for (int k = 0; k < KeyCount; k++)
            {
                cache.Remove("k" + k);
            }
            Thread.Sleep(100);

            Assert.True(observedMinSize >= 0, $"CurrentEstimatedSize drifted negative to {observedMinSize}.");

            long drainedSize = cache.GetCurrentStatistics().CurrentEstimatedSize ?? 0;
            Assert.True(drainedSize >= 0, $"CurrentEstimatedSize is negative after drain: {drainedSize}.");

            // The cache must still retain fresh, non-expiring entries (i.e., it is not latched).
            const int Probe = 512;
            int retained = 0;
            for (int i = 0; i < Probe; i++)
            {
                string key = "fresh-" + i;
                using (ICacheEntry entry = cache.CreateEntry(key))
                {
                    entry.Size = ValueSize;
                    entry.Value = payload;
                }

                if (cache.TryGetValue(key, out _))
                {
                    retained++;
                }
            }

            Assert.Equal(Probe, retained);
        }

        // The admission check used to give up after a fixed number of CompareExchange attempts and
        // report "over capacity" when it did. With the working set well under the limit, no entry can
        // be legitimately rejected, so every insert must be admitted and the tracked size must match
        // the sum of the entry sizes exactly.
        [ConditionalFact(typeof(PlatformDetection), nameof(PlatformDetection.IsMultithreadingSupported))]
        [OuterLoop]
        public void ConcurrentSet_WithRoomUnderLimit_AdmitsEveryEntryAndTracksSizeExactly()
        {
            const int EntriesPerThread = 20_000;
            const int EntrySize = 8;
            int threadCount = Math.Min(Math.Max(4, Environment.ProcessorCount), 16);
            long expectedSize = (long)threadCount * EntriesPerThread * EntrySize;

            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = expectedSize * 2, // twice the working set, so nothing can be rejected
                TrackStatistics = true
            });

            Task[] workers = new Task[threadCount];
            for (int t = 0; t < threadCount; t++)
            {
                int threadId = t;
                workers[t] = Task.Factory.StartNew(
                    () =>
                    {
                        for (int i = 0; i < EntriesPerThread; i++)
                        {
                            using ICacheEntry entry = cache.CreateEntry((threadId * EntriesPerThread) + i);
                            entry.Size = EntrySize;
                            entry.Value = i;
                        }
                    },
                    TaskCreationOptions.LongRunning);
            }

            Task.WaitAll(workers);

            Assert.Equal(threadCount * EntriesPerThread, cache.Count);
            Assert.Equal(expectedSize, cache.GetCurrentStatistics()!.CurrentEstimatedSize);
        }

        // A lost race has to be a separate answer from "does not fit", and it has to be retried rather
        // than turned into an eviction. Simulated losses make that state reachable without a collision
        // having to happen: every attempt reports a loss until the count runs out.
        [ConditionalFact]
        public void LostRace_IsRetriedAndAdmitsTheEntry()
        {
            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = 10,
                SizeAdmissionRetryLimit = 0,
                SizeAdmissionSimulatedLosses = 2
            });

            cache.Set("key", "value", new MemoryCacheEntryOptions { Size = 1 });

            Assert.True(cache.TryGetValue("key", out object? admitted));
            Assert.Equal("value", admitted);
            Assert.Equal(1, cache.Count);
            Assert.Equal(1, cache.Size);
        }

        // Once the backoff budget is spent the thread admits under the gate, so this covers that path as
        // well: with more simulated losses than the budget can burn through, the only way the entry can be
        // admitted is after the budget expired, which is where the gate takes over.
        [ConditionalFact]
        public void LostRace_AdmitsUnderTheGateAfterTheBudget()
        {
            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = 10,
                SizeAdmissionRetryLimit = 0,
                SizeAdmissionSimulatedLosses = 100_000
            });

            Stopwatch stopwatch = Stopwatch.StartNew();
            cache.Set("key", "value", new MemoryCacheEntryOptions { Size = 1 });
            stopwatch.Stop();

            Assert.True(cache.TryGetValue("key", out object? admitted));
            Assert.Equal("value", admitted);
            Assert.Equal(1, cache.Size);
            Assert.True(stopwatch.Elapsed >= TimeSpan.FromMilliseconds(0.02), $"the backoff budget was not spent: {stopwatch.Elapsed}");
        }

        // The gate must not admit an entry that genuinely does not fit, and it must answer that from the
        // size it reads under the gate rather than from the attempts that lost before it.
        [ConditionalFact]
        public void LostRace_StillRefusesAnEntryThatDoesNotFit()
        {
            const int SizeLimit = 10;

            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = SizeLimit,
                SizeAdmissionRetryLimit = 0,
                SizeAdmissionSimulatedLosses = 100_000
            });

            cache.Set("too-big", "value", new MemoryCacheEntryOptions { Size = SizeLimit + 1 });

            Assert.False(cache.TryGetValue("too-big", out _));
            Assert.Equal(0, cache.Count);
            Assert.Equal(0, cache.Size);

            cache.Set("fits", "value", new MemoryCacheEntryOptions { Size = SizeLimit });

            Assert.True(cache.TryGetValue("fits", out object? admitted));
            Assert.Equal("value", admitted);
            Assert.Equal(SizeLimit, cache.Size);
        }

        // A retry limit of zero makes every admission back off from its first lost attempt, so the
        // path a Set takes once it is contending is covered without relying on a collision to happen.
        // The working set is far below the limit, so nothing may be rejected, and the tracked size has
        // to match the sum of the entry sizes exactly.
        [ConditionalFact]
        public void BackoffAdmission_AdmitsEveryEntryAndTracksSizeExactly()
        {
            const int EntryCount = 10_000;
            const int EntrySize = 8;

            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = (long)EntryCount * EntrySize * 2,
                SizeAdmissionRetryLimit = 0,
                TrackStatistics = true
            });

            for (int i = 0; i < EntryCount; i++)
            {
                using ICacheEntry entry = cache.CreateEntry(i);
                entry.Size = EntrySize;
                entry.Value = i;
            }

            Assert.Equal(EntryCount, cache.Count);
            Assert.Equal((long)EntryCount * EntrySize, cache.Size);
            Assert.Equal((long)EntryCount * EntrySize, cache.GetCurrentStatistics()!.CurrentEstimatedSize);
        }

        // The admission can also answer "does not fit", and with the retry limit at zero that answer is
        // produced from a thread that backs off between attempts. Nothing about it may depend on
        // contention: the entry is refused with Capacity, the tracked size is untouched, and an entry
        // that does fit is still admitted.
        [ConditionalFact]
        public void BackoffAdmission_RefusesEntryThatDoesNotFitAndAdmitsTheNextOne()
        {
            const int SizeLimit = 10;

            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = SizeLimit,
                SizeAdmissionRetryLimit = 0
            });

            // The refusal is asserted on the cache state rather than on the post-eviction callback: the
            // callback is dispatched to the thread pool by design, so waiting for it here would make the
            // test depend on thread pool scheduling instead of on the admission decision.
            cache.Set("too-big", "value", new MemoryCacheEntryOptions { Size = SizeLimit + 1 });

            Assert.False(cache.TryGetValue("too-big", out _));
            Assert.Equal(0, cache.Count);
            Assert.Equal(0, cache.Size);

            cache.Set("fits", "value", new MemoryCacheEntryOptions { Size = SizeLimit });

            Assert.True(cache.TryGetValue("fits", out object? admitted));
            Assert.Equal("value", admitted);
            Assert.Equal(SizeLimit, cache.Size);
        }

        // The same key from several threads, every admission backing off from its first loss. A replace
        // that is admitted must leave the cache holding one entry of that size, and no Set may be
        // reported as a capacity eviction while the cache is far below its limit: a lost race is not a
        // full cache.
        [ConditionalFact(typeof(PlatformDetection), nameof(PlatformDetection.IsMultithreadingSupported))]
        [OuterLoop]
        public void ConcurrentReplaceWithBackoff_KeepsSizeExactAndEvictsNothing()
        {
            const int ThreadCount = 8;
            const int SetsPerThread = 2_000;
            const int EntrySize = 4;

            ConcurrentQueue<EvictionReason> evictionReasons = new();

            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = 1_000_000, // far larger than the working set below
                SizeAdmissionRetryLimit = 0,
                TrackStatistics = true
            });

            MemoryCacheEntryOptions options = new() { Size = EntrySize };
            options.RegisterPostEvictionCallback((_, _, reason, _) => evictionReasons.Enqueue(reason));

            Task[] workers = new Task[ThreadCount];
            for (int t = 0; t < ThreadCount; t++)
            {
                int threadId = t;
                workers[t] = Task.Factory.StartNew(
                    () =>
                    {
                        for (int i = 0; i < SetsPerThread; i++)
                        {
                            cache.Set("key", (threadId, i), options);
                        }
                    },
                    TaskCreationOptions.LongRunning);
            }

            Task.WaitAll(workers);

            // The callbacks run on the thread pool, so they are not joined by waiting for the workers.
            WaitForEvictionCallbacksToSettle(evictionReasons);
            Assert.Equal(1, cache.Count);
            Assert.True(cache.TryGetValue("key", out object? retained));
            Assert.IsType<(int, int)>(retained);
            Assert.Equal(EntrySize, cache.Size);
            Assert.DoesNotContain(EvictionReason.Capacity, evictionReasons);
        }

        // The same shape with the shipped retry limit, so both plain spinning and backing off are in
        // play. Which one an individual Set takes depends on timing; the invariants do not: every entry
        // is counted once, and nothing is evicted for capacity while the cache is far below its limit.
        [ConditionalFact(typeof(PlatformDetection), nameof(PlatformDetection.IsMultithreadingSupported))]
        [OuterLoop]
        public void ConcurrentSetReplace_KeepsSizeExactAndEvictsNothing()
        {
            const int KeyCount = 32;
            const int SetsPerThread = 2_000;
            const int EntrySize = 4;

            ConcurrentQueue<EvictionReason> evictionReasons = new();

            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = 1_000_000, // far larger than the working set below
                TrackStatistics = true
            });

            MemoryCacheEntryOptions options = new() { Size = EntrySize };
            options.RegisterPostEvictionCallback((_, _, reason, _) => evictionReasons.Enqueue(reason));

            Task[] workers = new Task[Math.Min(Math.Max(4, Environment.ProcessorCount), 16)];
            for (int t = 0; t < workers.Length; t++)
            {
                int threadId = t;
                workers[t] = Task.Factory.StartNew(
                    () =>
                    {
                        for (int i = 0; i < SetsPerThread; i++)
                        {
                            cache.Set("key" + ((threadId + i) % KeyCount), i, options);
                        }
                    },
                    TaskCreationOptions.LongRunning);
            }

            Task.WaitAll(workers);

            WaitForEvictionCallbacksToSettle(evictionReasons);
            Assert.Equal(KeyCount, cache.Count);
            Assert.Equal((long)KeyCount * EntrySize, cache.Size);
            Assert.DoesNotContain(EvictionReason.Capacity, evictionReasons);
        }

        // An admission must not answer "does not fit" from a size it read before it backed off: with
        // removals running alongside, that size can be obsolete by the time the next attempt is made.
        // Every insert here fits on its own and the limit is far above the working set, so a Capacity
        // answer can only be that stale read.
        [ConditionalFact(typeof(PlatformDetection), nameof(PlatformDetection.IsMultithreadingSupported))]
        [OuterLoop]
        public void Admission_WithConcurrentRemovals_NeverRefusesAnEntryThatFits()
        {
            const int KeyCount = 512;
            const int EntrySize = 4;
            const int SetsPerThread = 5_000;

            ConcurrentQueue<EvictionReason> evictionReasons = new();
            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = (long)KeyCount * EntrySize * 64, // room for every key many times over
                SizeAdmissionRetryLimit = 0,
                TrackStatistics = true
            });

            MemoryCacheEntryOptions options = new() { Size = EntrySize };
            options.RegisterPostEvictionCallback((_, _, reason, _) => evictionReasons.Enqueue(reason));

            using CancellationTokenSource stop = new();
            Task remover = Task.Factory.StartNew(
                () =>
                {
                    int key = 0;
                    while (!stop.IsCancellationRequested)
                    {
                        cache.Remove(key++ % KeyCount);
                    }
                },
                TaskCreationOptions.LongRunning);

            Task[] workers = new Task[Math.Min(Math.Max(4, Environment.ProcessorCount), 16)];
            for (int t = 0; t < workers.Length; t++)
            {
                int threadId = t;
                workers[t] = Task.Factory.StartNew(
                    () =>
                    {
                        for (int i = 0; i < SetsPerThread; i++)
                        {
                            cache.Set((threadId * 7) + (i % KeyCount), i, options);
                        }
                    },
                    TaskCreationOptions.LongRunning);
            }

            Task.WaitAll(workers);
            stop.Cancel();
            remover.Wait();

            WaitForEvictionCallbacksToSettle(evictionReasons);
            Assert.DoesNotContain(EvictionReason.Capacity, evictionReasons);
        }

        // Eviction callbacks are dispatched to the thread pool, so a reason recorded straight after the
        // workers finish can still be missing. Wait until the recorded reasons stop growing, and let the
        // cache settle with them, before anything is asserted about them.
        private static void WaitForEvictionCallbacksToSettle(ConcurrentQueue<EvictionReason> reasons)
        {
            int seen = -1;
            DateTime deadline = DateTime.UtcNow.AddSeconds(5);
            while (DateTime.UtcNow < deadline)
            {
                int count = reasons.Count;
                if (count == seen)
                {
                    return;
                }

                seen = count;
                Thread.Sleep(50);
            }
        }
    }
}
