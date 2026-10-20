package falag.youssef.messaging;

import falag.youssef.events.PageEvent;
import falag.youssef.events.PageEvents;
import java.util.function.Supplier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class VisitSupplier {
    @Bean
    public Supplier<PageEvent> pageEventSupplier() {
        return PageEvents::randomVisit;
    }
}
