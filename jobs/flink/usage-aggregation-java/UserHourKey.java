package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.regex.Pattern;

/** The five AGGREGATE KEY columns of usage_user_hourly, in DDL order. */
public record UserHourKey(long companyId, long organizationId, long userId, String meterId, Instant bucketStart) {
    private static final Pattern METER = Pattern.compile("[A-Za-z0-9_.-]{1,64}");

    public static UserHourKey fromEvent(UsageEventV1 event) {
        validate(event);
        return new UserHourKey(event.getCompanyId(), event.getOrganizationId(), event.getUserId(),
                event.getMeterId().toString(), event.getOccurredAt().truncatedTo(ChronoUnit.HOURS));
    }

    static void validate(UsageEventV1 event) {
        if (event.getCompanyId() <= 0 || event.getOrganizationId() <= 0 || event.getUserId() <= 0
                || !METER.matcher(event.getMeterId()).matches()) {
            throw new IllegalArgumentException("invalid usage key in " + event.getEventId());
        }
    }
}
