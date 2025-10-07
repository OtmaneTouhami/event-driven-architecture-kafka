package ma.enset.eventdrivenarchitecturekafka.controllers;

import lombok.AllArgsConstructor;
import ma.enset.eventdrivenarchitecturekafka.events.PageEvent;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Date;
import java.util.Random;

@RestController
@AllArgsConstructor
public class PageEventController {

    private final StreamBridge streamBridge;

    @GetMapping("/publish")
    public PageEvent publish(String name, String topic) {
        PageEvent pageEvent = new PageEvent(
                name,
                Math.random() > 0.5 ? "User1" : "User2",
                new Date(),
                10 + new Random().nextInt(10000)
                );
        streamBridge.send(topic, pageEvent);
        return pageEvent;
        
    }
}
