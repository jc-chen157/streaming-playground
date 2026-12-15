package dev.streamingplayground.usage;

import com.fasterxml.jackson.databind.JsonNode;
import dev.streamingplayground.usage.avro.UsageEventV1;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.SplittableRandom;
import java.util.UUID;
import java.util.stream.StreamSupport;
import org.apache.avro.Schema;

/** Stable per-record draws keep the data independent of scheduling and Kafka batching. */
record Scenario(long seed, Instant epoch, int companies, int organizations, int users,
                List<String> meters, int partitions, String distribution, double density,
                int rate, long count, String mode, String fixture, int lateEvery, int probeEvery,
                int historyDays) {
    private static final List<Schema.Field> STRESS_FIELDS = UsageEventV1.getClassSchema().getFields().stream()
            .dropWhile(field -> !field.name().equals("apiRead")).toList();
    private static final List<String> REGIONS = List.of("us-east", "eu-west", "ap-south", "ca-central");
    private static final List<String> CHANNELS = List.of("organic", "referral", "partner", "paid");
    private static final Instant SIGNUP_START = Instant.parse("2018-01-01T00:00:00Z");

    Scenario {
        if (companies < 1 || organizations < 1 || users < 1 || partitions < 1 || rate < 0 ||
                count < 1 || !(density >= 0 && density <= 1) || lateEvery < 0 || probeEvery < 0 ||
                historyDays < 1 || meters.isEmpty() || !UsageMeter.IDS.containsAll(meters) ||
                !Set.of("uniform", "hot", "hot_company").contains(distribution) ||
                !Set.of("live", "frozen", "replay", "history").contains(mode) ||
                !Set.of("generated", "direct", "duplicate", "invalid", "wide", "flink").contains(fixture)) {
            throw new IllegalArgumentException("invalid usage scenario");
        }
    }

    static Scenario read(JsonNode spec) {
        var meters = StreamSupport.stream(spec.path("meters").spliterator(), false)
                .map(JsonNode::asText).toList();
        return new Scenario(spec.path("seed").asLong(366),
                Instant.parse(spec.path("epoch_utc").asText("2026-01-01T00:00:00Z")),
                spec.path("companies").asInt(2), spec.path("organizations_per_company").asInt(3),
                spec.path("users_per_organization").asInt(20),
                spec.has("meters") ? meters : List.of("api_requests"),
                spec.path("partitions").asInt(3), spec.path("distribution").asText("uniform"),
                spec.path("feature_density").asDouble(0.2), spec.path("rate_eps").asInt(0),
                spec.required("count").asLong(), spec.path("mode").asText("frozen"),
                spec.path("fixture").asText("generated"), spec.path("late_every").asInt(0),
                spec.path("probe_every").asInt(0), spec.path("history_days").asInt(1));
    }

    boolean probe(long i) {
        return probeEvery > 0 && (i + 1) % probeEvery == 0;
    }

    int partition(UsageEventV1 event) {
        return Math.floorMod(key(event).hashCode(), partitions);
    }

    String key(UsageEventV1 event) {
        return event.getCompanyId() + "|" + event.getOrganizationId() + "|" +
                event.getUserId() + "|" + event.getMeterId();
    }

    UsageEventV1 eventAt(long index) {
        long i = fixture.equals("duplicate") && index == 1 ? 0 : index;
        var r = new SplittableRandom(seed + i * 0x9e3779b97f4a7c15L);
        boolean hot = !distribution.equals("uniform") && r.nextBoolean();
        long company = i == 0 || hot ? 1 : 1L + r.nextInt(companies);
        long organization = i == 0 ? 1 : 1L + r.nextInt(organizations);
        long user = i == 0 ? 1 : 1L + r.nextInt(users);
        String meter = meters.get(i == 0 ? 0 : r.nextInt(meters.size()));
        long elapsed = i == 0 ? 0 : r.nextLong(86_400_000L * historyDays);
        if (lateEvery > 0 && (i + 1) % lateEvery == 0) {
            elapsed = 0;
        }
        var event = UsageEventV1.newBuilder()
                .setEventId(UUID.nameUUIDFromBytes((seed + ":" + i).getBytes(StandardCharsets.UTF_8)).toString())
                .setOccurredAt(epoch.plusMillis(elapsed))
                .setPublishedAt(epoch.plusMillis(i))
                .setCompanyId(company).setOrganizationId(organization).setUserId(user)
                .setMeterId(probe(i) ? "probe_" + i : meter)
                .setUsageUnits(1)
                .build();
        if (fixture.equals("direct") || fixture.equals("flink")) {
            fixtureEvent(event, i);
        } else if (fixture.equals("wide")) {
            stressAllColumns(event);
        } else if (!probe(i)) {
            UsageMeter.parse(meter).populate(event, r, density);
        }
        assignSignup(event);
        return event;
    }

    /** The explicit wire-format fixture exercises every column, independent of product semantics. */
    private static void stressAllColumns(UsageEventV1 event) {
        for (Schema.Field field : STRESS_FIELDS) {
            Object value = switch (field.schema().getType()) {
                case BOOLEAN -> true;
                case LONG -> 3_000_000_000L + field.pos();
                case INT -> field.pos();
                default -> throw new IllegalStateException(field.name());
            };
            event.put(field.pos(), value);
        }
    }

    /** Reconstruct the same signup snapshot across runs, flushes, meters and event-time buckets. */
    private static void assignSignup(UsageEventV1 event) {
        long identity = event.getCompanyId() * 0x9e3779b97f4a7c15L
                ^ event.getOrganizationId() * 0xbf58476d1ce4e5b9L ^ event.getUserId();
        var profile = new SplittableRandom(identity);
        event.setUserCreatedAt(SIGNUP_START.plusMillis(profile.nextLong(365L * 86_400_000)));
        event.setSignupRegion(REGIONS.get(profile.nextInt(REGIONS.size())));
        event.setSignupChannel(CHANNELS.get(profile.nextInt(CHANNELS.size())));
    }

    private void fixtureEvent(UsageEventV1 event, long i) {
        event.setCompanyId(i == 6 ? 2 : 1);
        event.setOrganizationId(i == 7 ? 2 : 1);
        event.setUserId(i == 8 ? 2 : 1);
        event.setMeterId("api_requests");
        int[] minutes = {543, 548, 600, 1440, 550, 600, 600, 600, 600, 540, 549};
        int minute = fixture.equals("flink") && i == 1 ? 541 : minutes[(int) (i % minutes.length)];
        event.setOccurredAt(epoch.plusSeconds(60L * minute));
        event.setUsageUnits(fixture.equals("flink") ? (i == 0 ? 10 : 2) : (i == 0 ? 3 : 5));
        if (i == 5 || i == 6) {
            var meter = i == 5 ? UsageMeter.TRANSFER : UsageMeter.STORAGE;
            event.setMeterId(meter.id);
            meter.populate(event, new SplittableRandom(i), density);
            return;
        }
        event.setApiRead(true);
        event.setApiReadRequests(event.getUsageUnits());
        event.setApiCached(i == 0);
        event.setApiCachedRequests(i == 0 ? event.getUsageUnits() : 0);
        event.setApiItemsRead(event.getUsageUnits());
        event.setApiIncludedRequests(event.getUsageUnits());
        event.setRoundTripMs(i == 0 ? 175 : 40);
        event.setQueueDepth(i == 0 ? 3 : 17);
    }
}
