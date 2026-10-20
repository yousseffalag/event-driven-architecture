package falag.youssef.web;

import falag.youssef.events.PageEvent;
import falag.youssef.events.PageEvents;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
public class PageEventController {
    private final StreamBridge streamBridge;

    public PageEventController(StreamBridge streamBridge) {
        this.streamBridge = streamBridge;
    }

    @GetMapping("/publish")
    public PageEvent publish(@RequestParam(defaultValue = "P1") String name,
                             @RequestParam(defaultValue = "T2") String topic) {
        if (!name.equals("P1") && !name.equals("P2")) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "La page doit être P1 ou P2");
        }
        if (!topic.equals("T2") && !topic.equals("T3")) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Le topic doit être T2 ou T3");
        }

        PageEvent event = PageEvents.visit(name);
        if (!streamBridge.send(topic, "kafka", event)) {
            throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Publication indisponible");
        }
        return event;
    }
}
