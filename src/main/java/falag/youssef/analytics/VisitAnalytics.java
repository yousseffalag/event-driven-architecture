package falag.youssef.analytics;

import falag.youssef.events.PageEvent;
import java.time.Duration;
import java.util.function.Function;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.state.Stores;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.serializer.JsonSerde;

@Configuration
public class VisitAnalytics {
    public static final Duration WINDOW = Duration.ofSeconds(5);
    public static final String STORE = "count-store";

    @Bean
    public Function<KStream<String, PageEvent>, KStream<String, Long>> visitCounts() {
        return visits -> visits
                .filter((key, visit) -> visit != null && visit.name() != null && visit.duration() > 100)
                .selectKey((key, visit) -> visit.name())
                .groupByKey(Grouped.with(Serdes.String(), new JsonSerde<>(PageEvent.class)))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(WINDOW))
                .count(Materialized.as(Stores.inMemoryWindowStore(
                        STORE, Duration.ofMinutes(1), WINDOW, false)))
                .toStream()
                .selectKey((window, count) -> window.key());
    }
}
