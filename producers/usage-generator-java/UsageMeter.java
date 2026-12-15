package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.SplittableRandom;

/** Each meter sets one additive quantity and only its own supporting measurements. */
enum UsageMeter {
    API("api_requests"),
    STORAGE("storage_byte_seconds"),
    TRANSFER("egress_bytes");

    static final List<String> IDS = List.of(API.id, STORAGE.id, TRANSFER.id);
    final String id;

    UsageMeter(String id) {
        this.id = id;
    }

    static UsageMeter parse(String id) {
        for (var meter : values()) {
            if (meter.id.equals(id)) return meter;
        }
        throw new IllegalArgumentException("unknown usage meter: " + id);
    }

    void populate(UsageEventV1 event, SplittableRandom random, double density) {
        switch (this) {
            case API -> api(event, random, density);
            case STORAGE -> storage(event, random, density);
            case TRANSFER -> transfer(event, random, density);
        }
    }

    /** A batch of successful calls of the same operation, under one pricing tier. */
    private static void api(UsageEventV1 e, SplittableRandom r, double d) {
        int calls = r.nextInt(1, 51);
        e.setUsageUnits(calls);
        switch (r.nextInt(10)) {
            case 0 -> {
                e.setApiDelete(true);
                e.setApiDeleteRequests(calls);
                e.setApiItemsDeleted(calls);
            }
            case 1, 2 -> {
                e.setApiWrite(true);
                e.setApiWriteRequests(calls);
                e.setApiItemsWritten(calls);
            }
            case 3, 4 -> {
                int pageSize = r.nextInt(10, 101);
                e.setApiList(true);
                e.setApiListRequests(calls);
                e.setApiPageSize(pageSize);
                e.setApiItemsRead((long) calls * r.nextInt(1, pageSize + 1));
                e.setApiPaginated(r.nextDouble() < d);
                e.setApiFiltered(r.nextDouble() < d);
                e.setApiSorted(r.nextDouble() < d);
                if (e.getApiPaginated()) e.setApiPageNumber(r.nextInt(1, 21));
                if (e.getApiFiltered()) e.setApiFilterCount(r.nextInt(1, 5));
                if (e.getApiSorted()) e.setApiSortCount(r.nextInt(1, 3));
            }
            default -> {
                e.setApiRead(true);
                e.setApiReadRequests(calls);
                e.setApiItemsRead(calls);
            }
        }
        boolean readOnly = e.getApiRead() || e.getApiList();
        e.setApiIdempotent(readOnly || e.getApiDelete() || r.nextDouble() < d);
        e.setApiCached(readOnly && r.nextDouble() < d);
        if (e.getApiCached()) {
            e.setApiCachedRequests(calls);
            e.setApiCacheTtlSeconds(300);
            e.setApiCacheAgeSeconds(r.nextInt(300));
        }
        e.setApiRetried(e.getApiIdempotent() && r.nextDouble() < d / 4);
        if (e.getApiRetried()) {
            e.setApiRetryLimit(3);
            e.setApiRetries(r.nextInt(1, calls + 1));
            e.setApiResponseErrors(e.getApiRetries());
        }
        e.setApiBatch(calls > 1);
        e.setApiBatchSize(calls);
        e.setApiBatchRequests(e.getApiBatch() ? calls : 0);
        e.setApiPremium(r.nextDouble() < d);
        e.setApiPremiumRequests(e.getApiPremium() ? calls : 0);
        e.setApiOverage(r.nextDouble() < d);
        e.setApiOverageRequests(e.getApiOverage() ? calls : 0);
        e.setApiIncludedRequests(calls - e.getApiOverageRequests());
        e.setApiQuotaRemaining(e.getApiOverage() ? 0 : r.nextInt(1, 100_001));
        e.setApiSigned(r.nextDouble() < d);
        e.setApiAsync(e.getApiWrite() && r.nextDouble() < d);
        e.setApiStatusCode(e.getApiAsync() ? 202 : 200);
        e.setApiVersion(1);
        e.setApiExpanded(readOnly && r.nextDouble() < d);
        if (e.getApiExpanded()) e.setApiExpansionCount(r.nextInt(1, 4));
        e.setApiCompressed(!e.getApiDelete() && r.nextDouble() < d);
        e.setApiRequestBytes((long) calls * r.nextInt(100, 2_048));
        e.setApiResponseBytes((long) calls * r.nextInt(128, 16_384));
        e.setApiTimeoutMs(5000);
        e.setApiRateLimitPerMinute(e.getApiPremium() ? 6000 : 600);
        e.setRoundTripMs(r.nextInt(5, e.getApiCached() ? 25 : 351));
        e.setApiProcessingMillis((long) calls * r.nextInt(1, e.getRoundTripMs()));
        if (r.nextDouble() < d) e.setQueueDepth(r.nextInt(1, 65));
    }

    /** One object's occupancy for a minute, entirely inside one ten-minute bucket. */
    private static void storage(UsageEventV1 e, SplittableRandom r, double d) {
        e.setOccurredAt(e.getOccurredAt().truncatedTo(ChronoUnit.MINUTES));
        int bytes = r.nextInt(1, 65_537) * 1024;
        int seconds = 60;
        long units = (long) bytes * seconds;
        e.setUsageUnits(units);
        e.setStorageObjectBytes(bytes);
        e.setStorageSampleSeconds(seconds);
        e.setStorageObjectSeconds(seconds);
        switch (r.nextInt(10)) {
            case 0 -> {
                e.setStorageArchive(true);
                e.setStorageArchiveByteSeconds(units);
            }
            case 1, 2 -> {
                e.setStorageInfrequent(true);
                e.setStorageInfrequentByteSeconds(units);
            }
            default -> {
                e.setStorageStandard(true);
                e.setStorageStandardByteSeconds(units);
            }
        }
        e.setStorageOverage(r.nextDouble() < d);
        e.setStorageOverageByteSeconds(e.getStorageOverage() ? units : 0);
        e.setStorageIncludedByteSeconds(units - e.getStorageOverageByteSeconds());
        e.setStorageReplicated(r.nextDouble() < d);
        e.setStorageReplicaCount(e.getStorageReplicated() ? 3 : 1);
        e.setStorageReplicatedByteSeconds(e.getStorageReplicated() ? units : 0);
        e.setStorageReplicaByteSeconds(units * (e.getStorageReplicaCount() - 1));
        e.setStorageEncrypted(true);
        e.setStorageEncryptedByteSeconds(units);
        e.setStorageCustomerKey(r.nextDouble() < d);
        e.setStorageKeyVersion(e.getStorageCustomerKey() ? r.nextInt(1, 6) : 0);
        e.setStorageAgeDays(r.nextInt(1, 366));
        e.setStorageAccessAgeDays(r.nextInt(e.getStorageAgeDays() + 1));
        e.setStorageVersioned(r.nextDouble() < d);
        e.setStorageVersionNumber(e.getStorageVersioned() ? r.nextInt(2, 21) : 1);
        e.setStorageVersionedByteSeconds(e.getStorageVersioned() ? units : 0);
        e.setStorageSnapshot(r.nextDouble() < d);
        if (e.getStorageSnapshot()) {
            e.setStorageSnapshotByteSeconds(units);
            e.setStorageSnapshotAgeDays(r.nextInt(e.getStorageAgeDays() + 1));
        }
        e.setStorageCompressed(r.nextDouble() < d);
        e.setStorageOriginalBytes(e.getStorageCompressed() ? 2 * bytes : bytes);
        e.setStorageCompressedByteSeconds(e.getStorageCompressed() ? units : 0);
        e.setStorageShared(r.nextDouble() < d);
        e.setStoragePrivate(!e.getStorageShared());
        e.setStorageShareCount(e.getStorageShared() ? r.nextInt(1, 11) : 0);
        e.setStorageSharedByteSeconds(e.getStorageShared() ? units : 0);
        e.setStorageRetentionLock(r.nextDouble() < d);
        if (e.getStorageRetentionLock()) {
            e.setStorageRetentionDays(730);
            e.setStorageRemainingDays(730 - e.getStorageAgeDays());
            e.setStorageLockedByteSeconds(units);
        }
        e.setStorageTemporary(!e.getStorageRetentionLock() && e.getStorageStandard() && r.nextDouble() < d);
        e.setStorageTemporaryByteSeconds(e.getStorageTemporary() ? units : 0);
        e.setStorageBlockBytes(4096);
        e.setStorageMultipart(bytes > 8 * 1024 * 1024 && r.nextDouble() < d);
        e.setStoragePartCount(e.getStorageMultipart() ? Math.ceilDiv(bytes, 8 * 1024 * 1024) : 1);
        e.setStorageMultipartByteSeconds(e.getStorageMultipart() ? units : 0);
        e.setStorageTagged(r.nextDouble() < d);
        e.setStorageTagCount(e.getStorageTagged() ? r.nextInt(1, 9) : 0);
        e.setStorageBackup(!e.getStorageTemporary() && r.nextDouble() < d);
        e.setStorageBackupCopies(e.getStorageBackup() ? 1 : 0);
        e.setStorageBackupByteSeconds(e.getStorageBackup() ? units : 0);
    }

    /** One outbound response. Retransmitted bytes are tracked separately from delivered payload. */
    private static void transfer(UsageEventV1 e, SplittableRandom r, double d) {
        int fileBytes = r.nextInt(4_096, 64 * 1024 * 1024);
        e.setTransferFileBytes(fileBytes);
        e.setTransferRange(r.nextDouble() < d);
        int start = e.getTransferRange() ? r.nextInt(1, fileBytes / 2) : 0;
        e.setTransferRangeStart(start);
        e.setTransferRangeEnd(fileBytes);
        e.setTransferResumed(e.getTransferRange() && r.nextBoolean());
        e.setTransferResumeOffset(e.getTransferResumed() ? start : 0);
        e.setTransferOriginalBytes(fileBytes - start);
        e.setTransferCompressed(r.nextDouble() < d);
        e.setTransferCompressionLevel(e.getTransferCompressed() ? 6 : 0);
        int bytes = e.getTransferOriginalBytes() / (e.getTransferCompressed() ? 2 : 1);
        e.setUsageUnits(bytes);
        e.setTransferResumedBytes(e.getTransferResumed() ? bytes : 0);
        e.setTransferCompressedBytes(e.getTransferCompressed() ? bytes : 0);
        e.setTransferEncrypted(true);
        e.setTransferEncryptedBytes(bytes);
        e.setTransferPrivate(r.nextDouble() < d);
        e.setTransferPublic(!e.getTransferPrivate());
        e.setTransferPrivateBytes(e.getTransferPrivate() ? bytes : 0);
        e.setTransferPublicBytes(bytes - e.getTransferPrivateBytes());
        e.setTransferCrossRegion(r.nextDouble() < d);
        e.setTransferCrossRegionBytes(e.getTransferCrossRegion() ? bytes : 0);
        e.setTransferCached(e.getTransferPublic() && r.nextDouble() < d);
        e.setTransferCachedBytes(e.getTransferCached() ? bytes : 0);
        e.setTransferOriginBytes(bytes - e.getTransferCachedBytes());
        if (e.getTransferCached()) {
            e.setTransferCacheTtlSeconds(3600);
            e.setTransferCacheAgeSeconds(r.nextInt(3600));
        }
        e.setTransferOverage(r.nextDouble() < d);
        e.setTransferOverageBytes(e.getTransferOverage() ? bytes : 0);
        e.setTransferIncludedBytes(bytes - e.getTransferOverageBytes());
        switch (r.nextInt(3)) {
            case 0 -> {
                e.setTransferDownload(true);
                e.setTransferDownloadBytes(bytes);
            }
            case 1 -> {
                e.setTransferStreaming(true);
                e.setTransferStreamingBytes(bytes);
            }
            default -> {
                e.setTransferExport(true);
                e.setTransferExportBytes(bytes);
            }
        }
        e.setTransferSigned(r.nextDouble() < d);
        if (e.getTransferSigned()) e.setTransferSignedUrlExpirySeconds(900);
        e.setTransferAccelerated(e.getTransferPublic() && r.nextDouble() < d);
        e.setTransferBandwidthLimitMbps(e.getTransferAccelerated() ? 1000 : 100);
        e.setTransferChunked(bytes > 262144);
        e.setTransferChunkBytes(Math.min(bytes, 262144));
        e.setTransferSegments(Math.ceilDiv(bytes, e.getTransferChunkBytes()));
        e.setTransferParallelism((int) Math.min(4, e.getTransferSegments()));
        e.setTransferBufferBytes(65536);
        e.setTransferProtocolVersion(2);
        e.setTransferStatusCode(e.getTransferRange() ? 206 : 200);
        e.setTransferRetryLimit(3);
        e.setTransferRetried(r.nextDouble() < d / 4);
        if (e.getTransferRetried()) {
            e.setTransferRetryCount(r.nextInt(1, 4));
            e.setTransferRetryBytes((long) e.getTransferRetryCount() * e.getTransferChunkBytes());
        }
        e.setTransferFirstByteMs(r.nextInt(5, 101));
        e.setTransferDurationMillis(e.getTransferFirstByteMs()
                + Math.ceilDiv(bytes * 8L, e.getTransferBandwidthLimitMbps() * 1000L));
    }
}
