package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;
import java.time.Instant;
import java.util.function.ToLongFunction;

/** Immutable, unflushed increments for one UTC user-hour in usage_user_hourly column order. */
public record UserHourlyUsage(
        long companyId,
        long organizationId,
        long userId,
        String meterId,
        Instant bucketStart,

        // Fixed signup attributes, carried unchanged on every delta.
        Instant userCreatedAt,
        String signupRegion,
        String signupChannel,

        long eventCount,
        long usageUnits,

        // API requests flag counts
        long apiReadEvents,
        long apiWriteEvents,
        long apiListEvents,
        long apiDeleteEvents,
        long apiCachedEvents,
        long apiRetriedEvents,
        long apiBatchEvents,
        long apiPaginatedEvents,
        long apiFilteredEvents,
        long apiSortedEvents,
        long apiCompressedEvents,
        long apiPremiumEvents,
        long apiOverageEvents,
        long apiSignedEvents,
        long apiIdempotentEvents,
        long apiAsyncEvents,
        long apiExpandedEvents,

        // Storage flag counts
        long storageStandardEvents,
        long storageInfrequentEvents,
        long storageArchiveEvents,
        long storageReplicatedEvents,
        long storageEncryptedEvents,
        long storageVersionedEvents,
        long storageSnapshotEvents,
        long storageCompressedEvents,
        long storageSharedEvents,
        long storageRetentionLockEvents,
        long storageTemporaryEvents,
        long storageMultipartEvents,
        long storagePrivateEvents,
        long storageTaggedEvents,
        long storageOverageEvents,
        long storageCustomerKeyEvents,
        long storageBackupEvents,

        // Outbound transfer flag counts
        long transferPublicEvents,
        long transferPrivateEvents,
        long transferCrossRegionEvents,
        long transferCachedEvents,
        long transferCompressedEvents,
        long transferEncryptedEvents,
        long transferRangeEvents,
        long transferResumedEvents,
        long transferRetriedEvents,
        long transferStreamingEvents,
        long transferDownloadEvents,
        long transferExportEvents,
        long transferSignedEvents,
        long transferOverageEvents,
        long transferAcceleratedEvents,
        long transferChunkedEvents,

        // API requests counters
        long apiReadRequests,
        long apiWriteRequests,
        long apiListRequests,
        long apiDeleteRequests,
        long apiRequestBytes,
        long apiResponseBytes,
        long apiProcessingMillis,
        long apiCachedRequests,
        long apiRetries,
        long apiItemsRead,
        long apiItemsWritten,
        long apiItemsDeleted,
        long apiIncludedRequests,
        long apiOverageRequests,
        long apiBatchRequests,
        long apiPremiumRequests,
        long apiResponseErrors,

        // Storage counters
        long storageStandardByteSeconds,
        long storageInfrequentByteSeconds,
        long storageArchiveByteSeconds,
        long storageIncludedByteSeconds,
        long storageOverageByteSeconds,
        long storageReplicatedByteSeconds,
        long storageEncryptedByteSeconds,
        long storageVersionedByteSeconds,
        long storageSnapshotByteSeconds,
        long storageCompressedByteSeconds,
        long storageSharedByteSeconds,
        long storageLockedByteSeconds,
        long storageTemporaryByteSeconds,
        long storageMultipartByteSeconds,
        long storageBackupByteSeconds,
        long storageObjectSeconds,
        long storageReplicaByteSeconds,

        // Outbound transfer counters
        long transferPublicBytes,
        long transferPrivateBytes,
        long transferCrossRegionBytes,
        long transferCachedBytes,
        long transferOriginBytes,
        long transferIncludedBytes,
        long transferOverageBytes,
        long transferDownloadBytes,
        long transferStreamingBytes,
        long transferExportBytes,
        long transferResumedBytes,
        long transferRetryBytes,
        long transferEncryptedBytes,
        long transferCompressedBytes,
        long transferDurationMillis,
        long transferSegments,

        // Peaks of individual raw observations, never sums of partial aggregates.
        long maxUsageUnits,
        long maxRoundTripMs,
        long maxQueueDepth) {

    public UserHourKey key() {
        return new UserHourKey(companyId, organizationId, userId, meterId, bucketStart);
    }

    /** A null previous value starts a new delta, including after a timer has flushed this hour. */
    public static UserHourlyUsage process(UserHourlyUsage previous, UsageEventV1 event) {
        return accumulate(previous, event, UserHourKey.fromEvent(event));
    }

    // The daily branch uses the same 113-column layout, keyed by midnight instead of event hour.
    static UserHourlyUsage accumulate(UserHourlyUsage previous, UsageEventV1 event, UserHourKey key) {
        if (event.getSchemaVersion() != 1 || event.getUsageUnits() < 0) {
            throw new IllegalArgumentException("invalid usage event " + event.getEventId());
        }
        if (previous != null && !previous.key().equals(key)) {
            throw new IllegalArgumentException("event belongs to another user bucket: " + event.getEventId());
        }
        if (previous != null && (!previous.userCreatedAt().equals(event.getUserCreatedAt())
                || !previous.signupRegion().contentEquals(event.getSignupRegion())
                || !previous.signupChannel().contentEquals(event.getSignupChannel()))) {
            throw new IllegalArgumentException("conflicting signup profile for " + key);
        }
        return new UserHourlyUsage(
                key.companyId(), key.organizationId(), key.userId(), key.meterId(), key.bucketStart(),
                previous == null ? event.getUserCreatedAt() : previous.userCreatedAt(),
                previous == null ? event.getSignupRegion().toString() : previous.signupRegion(),
                previous == null ? event.getSignupChannel().toString() : previous.signupChannel(),
                sum(previous, UserHourlyUsage::eventCount, 1),
                sum(previous, UserHourlyUsage::usageUnits, event.getUsageUnits()),

                // API requests flag counts
                sum(previous, UserHourlyUsage::apiReadEvents, event.getApiRead() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiWriteEvents, event.getApiWrite() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiListEvents, event.getApiList() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiDeleteEvents, event.getApiDelete() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiCachedEvents, event.getApiCached() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiRetriedEvents, event.getApiRetried() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiBatchEvents, event.getApiBatch() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiPaginatedEvents, event.getApiPaginated() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiFilteredEvents, event.getApiFiltered() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiSortedEvents, event.getApiSorted() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiCompressedEvents, event.getApiCompressed() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiPremiumEvents, event.getApiPremium() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiOverageEvents, event.getApiOverage() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiSignedEvents, event.getApiSigned() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiIdempotentEvents, event.getApiIdempotent() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiAsyncEvents, event.getApiAsync() ? 1 : 0),
                sum(previous, UserHourlyUsage::apiExpandedEvents, event.getApiExpanded() ? 1 : 0),

                // Storage flag counts
                sum(previous, UserHourlyUsage::storageStandardEvents, event.getStorageStandard() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageInfrequentEvents, event.getStorageInfrequent() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageArchiveEvents, event.getStorageArchive() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageReplicatedEvents, event.getStorageReplicated() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageEncryptedEvents, event.getStorageEncrypted() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageVersionedEvents, event.getStorageVersioned() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageSnapshotEvents, event.getStorageSnapshot() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageCompressedEvents, event.getStorageCompressed() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageSharedEvents, event.getStorageShared() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageRetentionLockEvents, event.getStorageRetentionLock() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageTemporaryEvents, event.getStorageTemporary() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageMultipartEvents, event.getStorageMultipart() ? 1 : 0),
                sum(previous, UserHourlyUsage::storagePrivateEvents, event.getStoragePrivate() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageTaggedEvents, event.getStorageTagged() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageOverageEvents, event.getStorageOverage() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageCustomerKeyEvents, event.getStorageCustomerKey() ? 1 : 0),
                sum(previous, UserHourlyUsage::storageBackupEvents, event.getStorageBackup() ? 1 : 0),

                // Outbound transfer flag counts
                sum(previous, UserHourlyUsage::transferPublicEvents, event.getTransferPublic() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferPrivateEvents, event.getTransferPrivate() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferCrossRegionEvents, event.getTransferCrossRegion() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferCachedEvents, event.getTransferCached() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferCompressedEvents, event.getTransferCompressed() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferEncryptedEvents, event.getTransferEncrypted() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferRangeEvents, event.getTransferRange() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferResumedEvents, event.getTransferResumed() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferRetriedEvents, event.getTransferRetried() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferStreamingEvents, event.getTransferStreaming() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferDownloadEvents, event.getTransferDownload() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferExportEvents, event.getTransferExport() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferSignedEvents, event.getTransferSigned() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferOverageEvents, event.getTransferOverage() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferAcceleratedEvents, event.getTransferAccelerated() ? 1 : 0),
                sum(previous, UserHourlyUsage::transferChunkedEvents, event.getTransferChunked() ? 1 : 0),

                // API requests counters
                sum(previous, UserHourlyUsage::apiReadRequests, counter(event.getApiReadRequests(), event)),
                sum(previous, UserHourlyUsage::apiWriteRequests, counter(event.getApiWriteRequests(), event)),
                sum(previous, UserHourlyUsage::apiListRequests, counter(event.getApiListRequests(), event)),
                sum(previous, UserHourlyUsage::apiDeleteRequests, counter(event.getApiDeleteRequests(), event)),
                sum(previous, UserHourlyUsage::apiRequestBytes, counter(event.getApiRequestBytes(), event)),
                sum(previous, UserHourlyUsage::apiResponseBytes, counter(event.getApiResponseBytes(), event)),
                sum(previous, UserHourlyUsage::apiProcessingMillis, counter(event.getApiProcessingMillis(), event)),
                sum(previous, UserHourlyUsage::apiCachedRequests, counter(event.getApiCachedRequests(), event)),
                sum(previous, UserHourlyUsage::apiRetries, counter(event.getApiRetries(), event)),
                sum(previous, UserHourlyUsage::apiItemsRead, counter(event.getApiItemsRead(), event)),
                sum(previous, UserHourlyUsage::apiItemsWritten, counter(event.getApiItemsWritten(), event)),
                sum(previous, UserHourlyUsage::apiItemsDeleted, counter(event.getApiItemsDeleted(), event)),
                sum(previous, UserHourlyUsage::apiIncludedRequests, counter(event.getApiIncludedRequests(), event)),
                sum(previous, UserHourlyUsage::apiOverageRequests, counter(event.getApiOverageRequests(), event)),
                sum(previous, UserHourlyUsage::apiBatchRequests, counter(event.getApiBatchRequests(), event)),
                sum(previous, UserHourlyUsage::apiPremiumRequests, counter(event.getApiPremiumRequests(), event)),
                sum(previous, UserHourlyUsage::apiResponseErrors, counter(event.getApiResponseErrors(), event)),

                // Storage counters
                sum(previous, UserHourlyUsage::storageStandardByteSeconds, counter(event.getStorageStandardByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageInfrequentByteSeconds, counter(event.getStorageInfrequentByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageArchiveByteSeconds, counter(event.getStorageArchiveByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageIncludedByteSeconds, counter(event.getStorageIncludedByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageOverageByteSeconds, counter(event.getStorageOverageByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageReplicatedByteSeconds, counter(event.getStorageReplicatedByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageEncryptedByteSeconds, counter(event.getStorageEncryptedByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageVersionedByteSeconds, counter(event.getStorageVersionedByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageSnapshotByteSeconds, counter(event.getStorageSnapshotByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageCompressedByteSeconds, counter(event.getStorageCompressedByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageSharedByteSeconds, counter(event.getStorageSharedByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageLockedByteSeconds, counter(event.getStorageLockedByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageTemporaryByteSeconds, counter(event.getStorageTemporaryByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageMultipartByteSeconds, counter(event.getStorageMultipartByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageBackupByteSeconds, counter(event.getStorageBackupByteSeconds(), event)),
                sum(previous, UserHourlyUsage::storageObjectSeconds, counter(event.getStorageObjectSeconds(), event)),
                sum(previous, UserHourlyUsage::storageReplicaByteSeconds, counter(event.getStorageReplicaByteSeconds(), event)),

                // Outbound transfer counters
                sum(previous, UserHourlyUsage::transferPublicBytes, counter(event.getTransferPublicBytes(), event)),
                sum(previous, UserHourlyUsage::transferPrivateBytes, counter(event.getTransferPrivateBytes(), event)),
                sum(previous, UserHourlyUsage::transferCrossRegionBytes, counter(event.getTransferCrossRegionBytes(), event)),
                sum(previous, UserHourlyUsage::transferCachedBytes, counter(event.getTransferCachedBytes(), event)),
                sum(previous, UserHourlyUsage::transferOriginBytes, counter(event.getTransferOriginBytes(), event)),
                sum(previous, UserHourlyUsage::transferIncludedBytes, counter(event.getTransferIncludedBytes(), event)),
                sum(previous, UserHourlyUsage::transferOverageBytes, counter(event.getTransferOverageBytes(), event)),
                sum(previous, UserHourlyUsage::transferDownloadBytes, counter(event.getTransferDownloadBytes(), event)),
                sum(previous, UserHourlyUsage::transferStreamingBytes, counter(event.getTransferStreamingBytes(), event)),
                sum(previous, UserHourlyUsage::transferExportBytes, counter(event.getTransferExportBytes(), event)),
                sum(previous, UserHourlyUsage::transferResumedBytes, counter(event.getTransferResumedBytes(), event)),
                sum(previous, UserHourlyUsage::transferRetryBytes, counter(event.getTransferRetryBytes(), event)),
                sum(previous, UserHourlyUsage::transferEncryptedBytes, counter(event.getTransferEncryptedBytes(), event)),
                sum(previous, UserHourlyUsage::transferCompressedBytes, counter(event.getTransferCompressedBytes(), event)),
                sum(previous, UserHourlyUsage::transferDurationMillis, counter(event.getTransferDurationMillis(), event)),
                sum(previous, UserHourlyUsage::transferSegments, counter(event.getTransferSegments(), event)),

                Math.max(previous == null ? 0 : previous.maxUsageUnits(), event.getUsageUnits()),
                Math.max(previous == null ? 0 : previous.maxRoundTripMs(), counter(event.getRoundTripMs(), event)),
                Math.max(previous == null ? 0 : previous.maxQueueDepth(), counter(event.getQueueDepth(), event)));
    }

    private static long sum(UserHourlyUsage previous, ToLongFunction<UserHourlyUsage> measure, long increment) {
        return previous == null ? increment : Math.addExact(measure.applyAsLong(previous), increment);
    }

    private static long counter(long value, UsageEventV1 event) {
        if (value < 0) {
            throw new IllegalArgumentException("negative counter in " + event.getEventId());
        }
        return value;
    }
}
