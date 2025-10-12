# Event-Driven Architecture with Kafka — Lab Report

## Introduction
In this lab I implemented a small end-to-end event-driven application using Spring Boot, Spring Cloud Stream with Kafka/Kafka Streams, and a lightweight frontend that visualizes live analytics via Server-Sent Events. The main objectives were to model a simple domain event, produce and consume those events through Kafka, perform a windowed aggregation using Kafka Streams, and expose the aggregation results over HTTP as a live data stream that the browser can chart in real time.

- What I built quickly: a PageEvent model, a supplier that produces synthetic events, a consumer that logs them, a Kafka Streams topology that counts events per page over tumbling windows, REST endpoints to publish events and to expose analytics via SSE, and a small HTML page that charts the counts. I also used docker-compose to run Kafka locally.

## Table of Contents
- [Introduction](#introduction)
- [Architecture Overview](#architecture-overview)
- [Domain Event: PageEvent](#domain-event-pageevent)
- [Event Production and Consumption](#event-production-and-consumption)
- [Stream Processing Topology (Kafka Streams)](#stream-processing-topology-kafka-streams)
- [REST Layer and Interactive Queries](#rest-layer-and-interactive-queries)
- [Frontend: Live Chart via SSE](#frontend-live-chart-via-sse)
- [Configuration and Infrastructure](#configuration-and-infrastructure)
- [How to Run](#how-to-run)
- [Conclusion](#conclusion)

## Architecture Overview
The application follows an event-driven pattern where PageEvent instances are produced to Kafka, processed by a Kafka Streams topology that performs windowed counts per page, and the aggregated results are stored in a state store. Through Spring Cloud Stream’s InteractiveQueryService, the app exposes a live analytics endpoint that emits the latest counts as server-sent events. A minimal HTML page subscribes to that endpoint and renders the evolving counts as a streaming line chart.

## Domain Event: PageEvent

### Code
```java
package ma.enset.eventdrivenarchitecturekafka.events;

import java.util.Date;

public record PageEvent(String name, String user, Date date, long duration) {
}
```

### Explanation
I represented the domain event as a Java record for concise, immutable data. A PageEvent captures the page name, the user, the event timestamp, and a simulated duration. Using a record keeps the payload lightweight and serializable for transport over Kafka.

## Event Production and Consumption

### Code
```java
@Bean
public Consumer<PageEvent> pageEventConsumer() {
    return (input) -> {
        System.out.println("************");
        System.out.println(input.toString());
        System.out.println("************");
    };
}

@Bean
public Supplier<PageEvent> pageEventSupplier() {
    return () -> {
        return new PageEvent(
                Math.random() > 0.5 ? "Page1" : "Page2",
                Math.random() > 0.5 ? "User1" : "User2",
                new Date(),
                10 + new Random().nextInt(10000)
        );
    };
}
```

### Explanation
I created a Supplier bean that continuously generates synthetic PageEvent instances with random page names, users, and durations. This is useful for testing without external producers. I also added a Consumer bean that logs incoming events to verify that Kafka integration works and that the application is receiving messages properly. These functional beans are auto-bound by Spring Cloud Stream to Kafka topics according to the application configuration.

## Stream Processing Topology (Kafka Streams)

### Code
```java
@Bean
public Function<KStream<String, PageEvent>, KStream<String, Long>> kStream() {
    return (stream) ->
            stream
                    //.filter((k,v)->v.duration()>100)
                    .map((k, v) -> new KeyValue<>(v.name(), 0L))
                    .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
                    .windowedBy(TimeWindows.of(Duration.ofSeconds(5)))
                    //.aggregate(()->0.0, (k,v,total)->total+v, Materialized.as("total-store"))
                    .count(Materialized.as("count-store"))
                    .toStream()
                    .map((k, v) -> new KeyValue<>(k.key(), v));
}
```

### Explanation
I defined a Kafka Streams topology that transforms the incoming PageEvent stream to count events by page over five-second windows. The map step uses the page name as the new key and sets a dummy value to make counting straightforward. Then I group by the page name, apply a time window, and call count to materialize the counts into a state store named count-store. Finally, I convert the windowed keys back to plain strings so that downstream consumers and the REST layer can easily work with them.

## REST Layer and Interactive Queries

### Code
```java
@RestController
@AllArgsConstructor
public class PageEventController {

    private final StreamBridge streamBridge;
    private final InteractiveQueryService interactiveQueryService;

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

    @GetMapping(path = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Map<String, Long>> analytics() {
        return Flux.interval(Duration.ofSeconds(1))
                .map(sequence -> {
                    Map<String, Long> stringLongMap = new HashMap<>();
                    ReadOnlyWindowStore<String, Long> windowStore = interactiveQueryService.getQueryableStore("count-store", QueryableStoreTypes.windowStore());
                    Instant now = Instant.now();
                    Instant from = now.minusMillis(5000);
                    KeyValueIterator<Windowed<String>, Long> fetchAll = windowStore.fetchAll(from, now);
                    while (fetchAll.hasNext()) {
                        KeyValue<Windowed<String>, Long> next = fetchAll.next();
                        stringLongMap.put(next.key.key(), next.value);
                    }
                    return stringLongMap;
                });
    }
}
```

### Explanation
I added a /publish endpoint to manually send a PageEvent to a chosen Kafka topic using StreamBridge, which is convenient for ad-hoc testing. The /analytics endpoint is a server-sent events stream that emits the most recent counts once per second. It uses InteractiveQueryService to read from the Kafka Streams state store count-store between now minus five seconds and now, then maps the Windowed keys back to simple strings and returns a map of page name to count that the frontend can consume.

## Frontend: Live Chart via SSE

### Code
```html
<canvas id="chart2" width="600" height="400"></canvas>
<script>
    var index = -1;
    randomColor = function () {
        ++index;
        if (index >= colors.length) index = 0;
        return colors[index];
    }
    var pages = ["Page1", "Page2"];
    var colors = [
        {sroke: 'rgba(0, 255, 0, 1)', fill: 'rgba(0, 255, 0, 0.2)'},
        {sroke: 'rgba(255, 0, 0, 1)', fill: 'rgba(255, 0, 0, 0.2)'}
    ];
    var courbe = [];
    var smoothieChart = new SmoothieChart({tooltip: true});
    smoothieChart.streamTo(document.getElementById("chart2"), 500);
    pages.forEach(function (v) {
        courbe[v] = new TimeSeries();
        col = randomColor();
        smoothieChart.addTimeSeries(courbe[v], {
            strokeStyle: col.sroke, fillStyle: col.fill, lineWidth: 2
        });
    });
    var stockEventSource = new EventSource("/analytics");
    stockEventSource.addEventListener("message", function (event) {
        pages.forEach(function (v) {
            val = JSON.parse(event.data)[v];
            courbe[v].append(new Date().getTime(), val);
        });
    });
</script>
```

### Explanation
I used a very small HTML page with SmoothieChart to draw a streaming line chart. The browser opens an EventSource to the /analytics endpoint and, on each message, it parses the JSON and appends the latest value for each page series. This demonstrates a simple but effective way to visualize real-time stream processing results without complex frontend frameworks.

## Configuration and Infrastructure

### Code (docker-compose excerpt)
```yaml
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
  kafka:
    image: confluentinc/cp-kafka:7.5.0
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

### Explanation
I relied on docker-compose to run Kafka and Zookeeper locally for development. This avoids installing Kafka manually and gives me a reproducible environment for the lab. Spring Cloud Stream binds the functional beans to Kafka topics according to the configuration in application.properties and the conventions in the binder.

## How to Run
- Prerequisites: Docker and Docker Compose installed; JDK 17+ and Maven installed.
- Start Kafka: in the project root run `docker-compose up -d` and wait for brokers to be ready.
- Start the Spring Boot app: run `./mvnw spring-boot:run` or use your IDE to run EventDrivenArchitectureKafkaApplication.
- Generate events: open a browser and call `http://localhost:8080/publish?name=Page1&topic=page-event` (adjust topic to your binding). Repeat with different names if needed.
- Visualize analytics: navigate to `http://localhost:8080/` to see the live chart updating from the /analytics SSE stream.

Tip: If you want only synthetic traffic, rely on the pageEventSupplier and observe counts without manual publishing.

## Conclusion
This lab helped me connect multiple concepts into a coherent event-driven mini system. I modeled a simple event, produced and consumed it with Spring Cloud Stream over Kafka, built a Kafka Streams topology that performs windowed aggregations and materializes state, and exposed the results to the web using server-sent events. The small HTML page proved that the analytics are live and reactive. Overall, I now have a working reference for event-driven architecture with Kafka that I can extend with more complex transformations, schemas, and topics in future work.
