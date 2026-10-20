package falag.youssef.analytics;

import falag.youssef.events.PageEvent;
import java.time.Instant;
import java.util.Properties;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Produced;
import org.junit.jupiter.api.Test;
import org.springframework.kafka.support.serializer.JsonSerde;

import static org.assertj.core.api.Assertions.assertThat;

class VisitAnalyticsTest {
    @Test
    void countsOnlyLongVisitsPerPageAndStartsANewCountAtFiveSeconds() {
        var builder = new StreamsBuilder();
        var json = new JsonSerde<>(PageEvent.class);
        var stream = builder.stream("T3", Consumed.with(Serdes.String(), json));
        new VisitAnalytics().visitCounts().apply(stream).to("T4", Produced.with(Serdes.String(), Serdes.Long()));
        var settings = new Properties();
        settings.put(StreamsConfig.APPLICATION_ID_CONFIG, "visit-test");
        settings.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "unused:9092");

        try (var driver = new TopologyTestDriver(builder.build(), settings)) {
            var input = driver.createInputTopic("T3", Serdes.String().serializer(), json.serializer());
            var output = driver.createOutputTopic("T4", Serdes.String().deserializer(), Serdes.Long().deserializer());
            Instant start = Instant.parse("2026-10-20T09:00:00Z");
            input.pipeInput("client", new PageEvent("P1", "U1", start, 100), start);
            assertThat(output.isEmpty()).isTrue();
            input.pipeInput("client", new PageEvent("P1", "U1", start, 101), start);
            input.pipeInput("client", new PageEvent("P2", "U2", start, 260), start.plusMillis(100));
            input.pipeInput("client", new PageEvent("P1", "U2", start, 180), start.plusMillis(4999));
            input.pipeInput("client", new PageEvent("P1", "U1", start, 320), start.plusMillis(5000));

            var store = driver.<String, Long>getWindowStore(VisitAnalytics.STORE);
            assertThat(store.fetch("P1", start.toEpochMilli())).isEqualTo(2L);
            assertThat(store.fetch("P2", start.toEpochMilli())).isEqualTo(1L);
            assertThat(store.fetch("P1", start.plusSeconds(5).toEpochMilli())).isEqualTo(1L);
            assertThat(output.readKeyValuesToList()).extracting(record -> record.value)
                    .containsExactly(1L, 1L, 2L, 1L);
        }
    }
}
