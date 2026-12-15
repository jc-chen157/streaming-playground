package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/** Daily aggregation groups all event hours within a UTC day for a single user and meter. */
public record UserDayKey(long companyId, long organizationId, long userId, String meterId, Instant bucketStart) {
    public static UserDayKey fromEvent(UsageEventV1 event) {
        UserHourKey.validate(event);
        return new UserDayKey(event.getCompanyId(), event.getOrganizationId(), event.getUserId(),
                event.getMeterId().toString(), event.getOccurredAt().truncatedTo(ChronoUnit.DAYS));
    }
}
