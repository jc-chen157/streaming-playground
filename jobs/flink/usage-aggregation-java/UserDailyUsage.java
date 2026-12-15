package dev.streamingplayground.usage;

import dev.streamingplayground.usage.avro.UsageEventV1;

/** Reuse the immutable column layout and merge rules, keeping a separate midnight-keyed accumulator. */
public record UserDailyUsage(UserHourlyUsage columns) {
    public static UserDailyUsage process(UserDailyUsage previous, UsageEventV1 event) {
        var day = UserDayKey.fromEvent(event);
        var midnight = new UserHourKey(day.companyId(), day.organizationId(), day.userId(),
                day.meterId(), day.bucketStart());
        return new UserDailyUsage(UserHourlyUsage.accumulate(
                previous == null ? null : previous.columns(), event, midnight));
    }
}
