// Licensed to the .NET Foundation under one or more agreements.
// The .NET Foundation licenses this file to you under the MIT license.

using System;
using System.Collections.Concurrent;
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

        // A lost compare-exchange is not a decision. The loss is placed deterministically by the test
        // seam, which commits another write between this attempt's size read and its compare-exchange,
        // so the path is covered without waiting for a real collision. The entry must be admitted, and
        // nothing may be reported as a capacity eviction.
        [ConditionalFact]
        public void GatedAdmission_LostRaceIsRetriedInsteadOfReportedAsDoesNotFit()
        {
            const int SizeLimit = 100;

            MemoryCacheOptions options = new()
            {
                SizeLimit = SizeLimit,
                SizeAdmissionRetryLimit = 0
            };

            using MemoryCache cache = new(options);

            bool lost = false;
            options.AdmissionRaceHook = () =>
            {
                if (lost || cache.IsAdmissionGateHeld)
                {
                    return;
                }

                lost = true;
                cache.Set("noise", "value", new MemoryCacheEntryOptions { Size = 10 });
            };

            cache.Set("key", "value", new MemoryCacheEntryOptions { Size = 10 });

            Assert.True(lost, "the test seam did not fire, so no attempt was made to lose");
            Assert.True(cache.TryGetValue("key", out object? admitted));
            Assert.Equal("value", admitted);
            Assert.Equal(20, cache.Size);
        }

        // Losing more attempts than the spin budget allows has to escalate to the admission gate rather
        // than give up, and the escalated attempt has to run while the gate is held. The hook records
        // whether it was called with the gate held, and forces a loss on every lock free attempt before
        // that, so the escalation is reached deterministically.
        [ConditionalFact]
        public void GatedAdmission_RepeatedLossesEscalateToTheGateAndStillAdmit()
        {
            const int SizeLimit = 1_000;

            MemoryCacheOptions options = new()
            {
                SizeLimit = SizeLimit,
                SizeAdmissionRetryLimit = 0
            };

            using MemoryCache cache = new(options);

            int remainingLosses = 40; // more than the spin budget, so the escalation is reached
            int noise = 0;
            bool inHook = false;
            bool observedGateHeld = false;

            options.AdmissionRaceHook = () =>
            {
                if (cache.IsAdmissionGateHeld)
                {
                    observedGateHeld = true;
                    return;
                }

                if (inHook || remainingLosses <= 0)
                {
                    return;
                }

                remainingLosses--;
                inHook = true;
                try
                {
                    cache.Set("noise" + noise++, "value", new MemoryCacheEntryOptions { Size = 1 });
                }
                finally
                {
                    inHook = false;
                }
            };

            cache.Set("key", "value", new MemoryCacheEntryOptions { Size = 1 });

            Assert.True(observedGateHeld, "the escalated attempt did not run with the admission gate held");
            Assert.True(cache.TryGetValue("key", out object? admitted));
            Assert.Equal("value", admitted);
            Assert.Equal(noise + 1L, cache.Size);
        }

        // The answer that is a decision is untouched by the third one: an entry that does not fit is
        // still refused, and the total is left exactly as it was.
        [ConditionalFact]
        public void GatedAdmission_CompensatesNothingWhenTheEntryDoesNotFit()
        {
            const int SizeLimit = 10;

            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = SizeLimit,
                SizeAdmissionRetryLimit = 0
            });

            cache.Set("resident", "value", new MemoryCacheEntryOptions { Size = 6 });
            cache.Set("too-big", "value", new MemoryCacheEntryOptions { Size = SizeLimit });

            Assert.False(cache.TryGetValue("too-big", out _));
            Assert.Equal(6, cache.Size);
            Assert.True(cache.TryGetValue("resident", out object? resident));
            Assert.Equal("value", resident);
        }

        // A replacement that fits once the entry it replaces is accounted for is admitted, and the
        // tracked size ends up as the new entry's size alone.
        [ConditionalFact]
        public void GatedAdmission_ReplacementThatFitsAtTheLimitIsAdmitted()
        {
            const int SizeLimit = 10;

            using MemoryCache cache = new(new MemoryCacheOptions
            {
                SizeLimit = SizeLimit,
                SizeAdmissionRetryLimit = 0
            });

            cache.Set("key", "first", new MemoryCacheEntryOptions { Size = 6 });
            cache.Set("key", "second", new MemoryCacheEntryOptions { Size = 5 });

            Assert.True(cache.TryGetValue("key", out object? value));
            Assert.Equal("second", value);
            Assert.Equal(5, cache.Size);
            Assert.Equal(1, cache.Count);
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
