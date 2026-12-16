// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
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

        // A retry limit of zero sends every admission through the queued path, so the path a Set takes
        // once it has lost the lock-free race is covered without relying on a collision to happen. The
        // working set is far below the limit, so nothing may be rejected, and the tracked size has to
        // match the sum of the entry sizes exactly.
        [ConditionalFact]
        public void QueuedAdmission_AdmitsEveryEntryAndTracksSizeExactly()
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

        // The same key from several threads, every admission through the queued path. A replace that is
        // admitted must leave the cache holding one entry of that size, and no Set may be reported as a
        // capacity eviction while the cache is far below its limit: a lost race is not a full cache.
        [ConditionalFact(typeof(PlatformDetection), nameof(PlatformDetection.IsMultithreadingSupported))]
        [OuterLoop]
        public void ConcurrentReplaceThroughQueuedPath_KeepsSizeExactAndEvictsNothing()
        {
            const int ThreadCount = 8;
            const int SetsPerThread = 2_000;
            const int EntrySize = 4;

            long capacityEvictions = 0;

            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = 1_000_000, // far larger than the working set below
                SizeAdmissionRetryLimit = 0,
                TrackStatistics = true
            });

            MemoryCacheEntryOptions options = new() { Size = EntrySize };
            options.RegisterPostEvictionCallback(
                (_, _, reason, _) =>
                {
                    if (reason == EvictionReason.Capacity)
                    {
                        Interlocked.Increment(ref capacityEvictions);
                    }
                });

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

            Assert.Equal(0, capacityEvictions);
            Assert.Equal(1, cache.Count);
            Assert.True(cache.TryGetValue("key", out object? retained));
            Assert.IsType<(int, int)>(retained);
            Assert.Equal(EntrySize, cache.Size);
        }

        // The same shape with the shipped retry limit, so the lock-free attempts and the handoff to the
        // queued path are both in play. Which one an individual Set takes depends on timing; the
        // invariants do not: every entry is counted once, and nothing is evicted for capacity while the
        // cache is far below its limit.
        [ConditionalFact(typeof(PlatformDetection), nameof(PlatformDetection.IsMultithreadingSupported))]
        [OuterLoop]
        public void ConcurrentSetReplaceAcrossBothAdmissionPaths_KeepsSizeExactAndEvictsNothing()
        {
            const int KeyCount = 32;
            const int SetsPerThread = 2_000;
            const int EntrySize = 4;

            long capacityEvictions = 0;

            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = 1_000_000, // far larger than the working set below
                TrackStatistics = true
            });

            MemoryCacheEntryOptions options = new() { Size = EntrySize };
            options.RegisterPostEvictionCallback(
                (_, _, reason, _) =>
                {
                    if (reason == EvictionReason.Capacity)
                    {
                        Interlocked.Increment(ref capacityEvictions);
                    }
                });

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

            Assert.Equal(0, capacityEvictions);
            Assert.Equal(KeyCount, cache.Count);
            Assert.Equal((long)KeyCount * EntrySize, cache.Size);
        }
    }
}
