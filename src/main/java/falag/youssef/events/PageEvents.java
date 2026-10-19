package falag.youssef.events;

import java.time.Instant;
import java.util.concurrent.ThreadLocalRandom;

public final class PageEvents {
    private PageEvents() {
    }

    public static PageEvent visit(String page) {
        var random = ThreadLocalRandom.current();
        return new PageEvent(page, random.nextBoolean() ? "U1" : "U2",
                Instant.now(), random.nextLong(20, 501));
    }

    public static PageEvent randomVisit() {
        return visit(ThreadLocalRandom.current().nextBoolean() ? "P1" : "P2");
    }
}
