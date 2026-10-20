package falag.youssef.web;

import falag.youssef.analytics.VisitAnalytics;
import java.time.Duration;
import java.time.Instant;
import org.apache.kafka.streams.state.QueryableStoreTypes;
import org.apache.kafka.streams.state.ReadOnlyWindowStore;
import org.springframework.cloud.stream.binder.kafka.streams.InteractiveQueryService;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

@RestController
public class AnalyticsController {
    private final InteractiveQueryService queries;

    public AnalyticsController(InteractiveQueryService queries) {
        this.queries = queries;
    }

    public record Snapshot(Instant at, Instant windowStart, long p1, long p2) {
    }

    @GetMapping(value = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Snapshot> analytics() {
        return Flux.interval(Duration.ZERO, Duration.ofSeconds(1))
                .concatMap(tick -> Mono.fromCallable(this::snapshot)
                        .subscribeOn(Schedulers.boundedElastic()));
    }

    private Snapshot snapshot() {
        ReadOnlyWindowStore<String, Long> store = queries.getQueryableStoreType(
                VisitAnalytics.STORE, QueryableStoreTypes.windowStore());
        Instant now = Instant.now();
        long millis = now.toEpochMilli();
        long start = millis - Math.floorMod(millis, VisitAnalytics.WINDOW.toMillis());
        return new Snapshot(now, Instant.ofEpochMilli(start),
                count(store, "P1", start), count(store, "P2", start));
    }

    private static long count(ReadOnlyWindowStore<String, Long> store, String page, long start) {
        Long count = store.fetch(page, start);
        return count == null ? 0 : count;
    }
}
