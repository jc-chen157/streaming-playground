package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageUserDailyDeltaV1;
import dev.streamingplayground.usage.avro.UsageUserHourlyDeltaV1;

/** Construct a fresh Avro output at flush time. No Avro object is retained in keyed state. */
final class UsageProjection {
    private UsageProjection() {}

    static UsageUserDailyDeltaV1 toDelta(UserDailyUsage row) {
        // ContractTest checks field names, order and types across the two writer schemas.
        var columns = toDelta(row.columns());
        var daily = new UsageUserDailyDeltaV1();
        for (var field : daily.getSchema().getFields()) {
            daily.put(field.pos(), columns.get(field.pos()));
        }
        return daily;
    }

    static UsageUserHourlyDeltaV1 toDelta(UserHourlyUsage row) {
        var delta = new UsageUserHourlyDeltaV1();
        delta.setCompanyId(row.companyId());
        delta.setOrganizationId(row.organizationId());
        delta.setUserId(row.userId());
        delta.setMeterId(row.meterId());
        delta.setBucketStart(row.bucketStart());
        delta.setUserCreatedAt(row.userCreatedAt());
        delta.setSignupRegion(row.signupRegion());
        delta.setSignupChannel(row.signupChannel());
        delta.setEventCount(row.eventCount());
        delta.setUsageUnits(row.usageUnits());

        // API requests flag counts
        delta.setApiReadEvents(row.apiReadEvents());
        delta.setApiWriteEvents(row.apiWriteEvents());
        delta.setApiListEvents(row.apiListEvents());
        delta.setApiDeleteEvents(row.apiDeleteEvents());
        delta.setApiCachedEvents(row.apiCachedEvents());
        delta.setApiRetriedEvents(row.apiRetriedEvents());
        delta.setApiBatchEvents(row.apiBatchEvents());
        delta.setApiPaginatedEvents(row.apiPaginatedEvents());
        delta.setApiFilteredEvents(row.apiFilteredEvents());
        delta.setApiSortedEvents(row.apiSortedEvents());
        delta.setApiCompressedEvents(row.apiCompressedEvents());
        delta.setApiPremiumEvents(row.apiPremiumEvents());
        delta.setApiOverageEvents(row.apiOverageEvents());
        delta.setApiSignedEvents(row.apiSignedEvents());
        delta.setApiIdempotentEvents(row.apiIdempotentEvents());
        delta.setApiAsyncEvents(row.apiAsyncEvents());
        delta.setApiExpandedEvents(row.apiExpandedEvents());

        // Storage flag counts
        delta.setStorageStandardEvents(row.storageStandardEvents());
        delta.setStorageInfrequentEvents(row.storageInfrequentEvents());
        delta.setStorageArchiveEvents(row.storageArchiveEvents());
        delta.setStorageReplicatedEvents(row.storageReplicatedEvents());
        delta.setStorageEncryptedEvents(row.storageEncryptedEvents());
        delta.setStorageVersionedEvents(row.storageVersionedEvents());
        delta.setStorageSnapshotEvents(row.storageSnapshotEvents());
        delta.setStorageCompressedEvents(row.storageCompressedEvents());
        delta.setStorageSharedEvents(row.storageSharedEvents());
        delta.setStorageRetentionLockEvents(row.storageRetentionLockEvents());
        delta.setStorageTemporaryEvents(row.storageTemporaryEvents());
        delta.setStorageMultipartEvents(row.storageMultipartEvents());
        delta.setStoragePrivateEvents(row.storagePrivateEvents());
        delta.setStorageTaggedEvents(row.storageTaggedEvents());
        delta.setStorageOverageEvents(row.storageOverageEvents());
        delta.setStorageCustomerKeyEvents(row.storageCustomerKeyEvents());
        delta.setStorageBackupEvents(row.storageBackupEvents());

        // Outbound transfer flag counts
        delta.setTransferPublicEvents(row.transferPublicEvents());
        delta.setTransferPrivateEvents(row.transferPrivateEvents());
        delta.setTransferCrossRegionEvents(row.transferCrossRegionEvents());
        delta.setTransferCachedEvents(row.transferCachedEvents());
        delta.setTransferCompressedEvents(row.transferCompressedEvents());
        delta.setTransferEncryptedEvents(row.transferEncryptedEvents());
        delta.setTransferRangeEvents(row.transferRangeEvents());
        delta.setTransferResumedEvents(row.transferResumedEvents());
        delta.setTransferRetriedEvents(row.transferRetriedEvents());
        delta.setTransferStreamingEvents(row.transferStreamingEvents());
        delta.setTransferDownloadEvents(row.transferDownloadEvents());
        delta.setTransferExportEvents(row.transferExportEvents());
        delta.setTransferSignedEvents(row.transferSignedEvents());
        delta.setTransferOverageEvents(row.transferOverageEvents());
        delta.setTransferAcceleratedEvents(row.transferAcceleratedEvents());
        delta.setTransferChunkedEvents(row.transferChunkedEvents());

        // API requests counters
        delta.setApiReadRequests(row.apiReadRequests());
        delta.setApiWriteRequests(row.apiWriteRequests());
        delta.setApiListRequests(row.apiListRequests());
        delta.setApiDeleteRequests(row.apiDeleteRequests());
        delta.setApiRequestBytes(row.apiRequestBytes());
        delta.setApiResponseBytes(row.apiResponseBytes());
        delta.setApiProcessingMillis(row.apiProcessingMillis());
        delta.setApiCachedRequests(row.apiCachedRequests());
        delta.setApiRetries(row.apiRetries());
        delta.setApiItemsRead(row.apiItemsRead());
        delta.setApiItemsWritten(row.apiItemsWritten());
        delta.setApiItemsDeleted(row.apiItemsDeleted());
        delta.setApiIncludedRequests(row.apiIncludedRequests());
        delta.setApiOverageRequests(row.apiOverageRequests());
        delta.setApiBatchRequests(row.apiBatchRequests());
        delta.setApiPremiumRequests(row.apiPremiumRequests());
        delta.setApiResponseErrors(row.apiResponseErrors());

        // Storage counters
        delta.setStorageStandardByteSeconds(row.storageStandardByteSeconds());
        delta.setStorageInfrequentByteSeconds(row.storageInfrequentByteSeconds());
        delta.setStorageArchiveByteSeconds(row.storageArchiveByteSeconds());
        delta.setStorageIncludedByteSeconds(row.storageIncludedByteSeconds());
        delta.setStorageOverageByteSeconds(row.storageOverageByteSeconds());
        delta.setStorageReplicatedByteSeconds(row.storageReplicatedByteSeconds());
        delta.setStorageEncryptedByteSeconds(row.storageEncryptedByteSeconds());
        delta.setStorageVersionedByteSeconds(row.storageVersionedByteSeconds());
        delta.setStorageSnapshotByteSeconds(row.storageSnapshotByteSeconds());
        delta.setStorageCompressedByteSeconds(row.storageCompressedByteSeconds());
        delta.setStorageSharedByteSeconds(row.storageSharedByteSeconds());
        delta.setStorageLockedByteSeconds(row.storageLockedByteSeconds());
        delta.setStorageTemporaryByteSeconds(row.storageTemporaryByteSeconds());
        delta.setStorageMultipartByteSeconds(row.storageMultipartByteSeconds());
        delta.setStorageBackupByteSeconds(row.storageBackupByteSeconds());
        delta.setStorageObjectSeconds(row.storageObjectSeconds());
        delta.setStorageReplicaByteSeconds(row.storageReplicaByteSeconds());

        // Outbound transfer counters
        delta.setTransferPublicBytes(row.transferPublicBytes());
        delta.setTransferPrivateBytes(row.transferPrivateBytes());
        delta.setTransferCrossRegionBytes(row.transferCrossRegionBytes());
        delta.setTransferCachedBytes(row.transferCachedBytes());
        delta.setTransferOriginBytes(row.transferOriginBytes());
        delta.setTransferIncludedBytes(row.transferIncludedBytes());
        delta.setTransferOverageBytes(row.transferOverageBytes());
        delta.setTransferDownloadBytes(row.transferDownloadBytes());
        delta.setTransferStreamingBytes(row.transferStreamingBytes());
        delta.setTransferExportBytes(row.transferExportBytes());
        delta.setTransferResumedBytes(row.transferResumedBytes());
        delta.setTransferRetryBytes(row.transferRetryBytes());
        delta.setTransferEncryptedBytes(row.transferEncryptedBytes());
        delta.setTransferCompressedBytes(row.transferCompressedBytes());
        delta.setTransferDurationMillis(row.transferDurationMillis());
        delta.setTransferSegments(row.transferSegments());

        delta.setMaxUsageUnits(row.maxUsageUnits());
        delta.setMaxRoundTripMs(row.maxRoundTripMs());
        delta.setMaxQueueDepth(row.maxQueueDepth());
        return delta;
    }
}
