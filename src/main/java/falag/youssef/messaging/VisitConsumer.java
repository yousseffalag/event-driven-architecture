package falag.youssef.messaging;

import falag.youssef.events.PageEvent;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class VisitConsumer {
    private static final Logger log = LoggerFactory.getLogger(VisitConsumer.class);

    @Bean
    public Consumer<PageEvent> pageEventConsumer() {
        return event -> log.info("T2 | page={} user={} date={} duration={} ms",
                event.name(), event.user(), event.date(), event.duration());
    }
}
