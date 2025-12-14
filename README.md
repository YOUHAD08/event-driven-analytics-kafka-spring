# 📊 Event-Driven Architecture with Spring Cloud Streams, Kafka & Kafka Streams

A complete implementation of Event-Driven Architecture demonstrating real-time data processing, streaming, and analytics using Spring Cloud Streams, Apache Kafka, and Kafka Streams.

## 🏗️ Architecture Overview

<p align="center">
  <img src="images/architecture_1.png" alt="Architecture 1" width="45%" />
  <img src="images/architecture_2.png" alt="Architecture 2" width="45%" />
</p>

---

## 🎯 Technologies Used

- **Spring Boot 3.x** - Application framework
- **Spring Cloud Stream 4.x** - Event streaming abstraction
- **Apache Kafka 7.3.0** - Distributed event streaming platform
- **Kafka Streams** - Stream processing library
- **Spring WebFlux** - Reactive web framework
- **Docker & Docker Compose** - Containerization
- **SmoothieChart.js** - Real-time chart visualization

---

## 📋 Prerequisites

- Java 17 or higher
- Docker Desktop
- Maven 3.6+
- A terminal/command prompt

---

## 🚀 Getting Started - Step by Step

### **Step 1: Start Kafka Infrastructure**

First, start Zookeeper and Kafka broker using Docker Compose:

```bash
  docker-compose up
```

**Expected Output:** You should see two containers running:
- `youhad_zookeeper` on port 2181
- `youhad_broker` on port 9092

![docker_compose](images/docker_compose.png)

✅ **Verify containers are running:**

![docker_ps](images/docker_ps.png)

---

### **Step 2: Test Kafka with Console Producer & Consumer**

#### **2.1 Open a Consumer in Terminal 1:**

![docker_consumer](images/docker_consumer_1.png)

This terminal will now **listen** for messages on `topic_1`.

#### **2.2 Open a Producer in Terminal 2:**

![docker_producer](images/docker_producer.png)

#### **2.3 Test the Connection:**

In the **producer terminal**, type some messages

![test_connection](images/test_connection.gif)

You should see these messages **appear immediately** in the **consumer terminal**! 🎉

---

### **Step 3: Create a Spring Boot Producer (REST API)**

Now let's create a REST API that produces events to Kafka.

#### **3.1 The Controller Code:**

```java
@RestController
public class PageEventController {
    @Autowired
    private StreamBridge streamBridge;

    @GetMapping("/publish")
    public PageEvent publish(String name, String topic) {
        PageEvent pageEvent = new PageEvent(
            name, 
            Math.random() > 0.5 ? "U1" : "U2", 
            new Date(), 
            new Random().nextInt(1000)
        );
        streamBridge.send(topic, pageEvent);
        return pageEvent;
    }
}
```

#### **3.2 Test the REST Producer:**

**Terminal 1 - Start Console Consumer:**

![docker_consumer](images/docker_consumer_1.png)

**Browser/Postman - Send Request:**

```
http://localhost:8080/publish?name=HomePage&topic=topic_1
```
You should see the **JSON event appear in the terminal consumer**! 🚀

![test_rest_connection](images/test_rest_connection.gif)

---

### **Step 4: Create a Spring Cloud Stream Consumer**

Now let's create a Java consumer that processes events.

#### **4.1 The Consumer Code:**

```java
@Component
public class PageEventConsumer {
    
    @Bean
    public Consumer<PageEvent> consumer() {
        return (input) -> {
            System.out.println("------ Received PageEvent ------");
            System.out.println(input.toString());
            System.out.println("---------------------------------");
        };
    }
}
```

#### **4.2 Configuration:**

Add to `application.properties`:
```properties
spring.cloud.stream.bindings.consumer-in-0.destination=topic_1
spring.cloud.function.definition=consumer
```

#### **4.3 Test Both Consumers:**

Now when you send an event via the REST API:
```
http://localhost:8080/publish?name=HomePage&topic=topic_1
```

You'll see the event in **TWO places**:
1. ✅ Terminal console consumer
2. ✅ Spring Boot application logs

![test_consumers](images/test_consumers.gif)
---

### **Step 5: Create an Auto-Generating Supplier**

Let's create a supplier that automatically generates events every 200ms.

#### **5.1 The Supplier Code:**

```java
@Component
public class PageEventSupplier {
    
    @Bean
    public Supplier<PageEvent> supplier() {
        return () -> new PageEvent(
            Math.random() > 0.5 ? "P1" : "P2",
            Math.random() > 0.5 ? "U1" : "U2",
            new Date(),
            10 + new Random().nextInt(10000)
        );
    }
}
```

#### **5.2 Configuration:**

Add to `application.properties`:
```properties
spring.cloud.stream.bindings.supplier-out-0.destination=topic_2
spring.cloud.stream.bindings.supplier-out-0.producer.poller.fixed-delay=200
spring.cloud.function.definition=consumer;supplier
```

#### **5.3 Watch Auto-Generated Events:**

Open a console consumer:


![docker_consumer2](images/docker_consumer_2.png)

You should see **PageEvents appearing automatically every 200ms**! ⚡

![auto_generated_events](images/auto_generated_events.gif)
---

### **Step 6: Add Kafka Streams Processing**

Now let's process the stream with Kafka Streams - filtering, grouping, and counting!

#### **6.1 The Kafka Streams Processor:**

```java
@Component
public class PageEventStreamProcessor {
    
    @Bean
    public Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamFunction() {
        return (stream) -> stream
            .filter((k, v) -> v.duration() > 100)  // Filter events > 100ms
            .map((k, v) -> new KeyValue<>(v.name(), v.duration()))  // Map to (page, duration)
            .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))  // Group by page name
            .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5)))  // 5-second windows
            .count(Materialized.as("count-store"))  // Count events per page
            .toStream()
            .map((k, v) -> new KeyValue<>(k.key(), v));  // Extract window key
    }
}
```

#### **6.2 Configuration:**

Add to `application.properties`:
```properties
spring.cloud.stream.bindings.kStreamFunction-in-0.destination=topic_2
spring.cloud.stream.bindings.kStreamFunction-out-0.destination=topic_3
spring.cloud.function.definition=consumer;supplier;kStreamFunction
```

#### **6.3 Visualize the Stream Processing:**

**Terminal 1 - Input (topic_2):**

![docker_consumer_2](images/docker_consumer_2.png)

**Terminal 2 - Output (topic_3):**

![docker_consumer_3](images/docker_consumer_3.png)

You'll see:
- **Terminal 1:** Raw PageEvents streaming in
- **Terminal 2:** Processed results: `P1	5` (page P1 has 5 events)

![stream](images/stream.gif)
---

### **Step 7: Create Real-Time Analytics API**

Now let's expose the Kafka Streams state store via a REST API using Server-Sent Events (SSE).

#### **7.1 The Analytics Endpoint:**

```java
@RestController
public class PageEventController {
    
    @Autowired
    private InteractiveQueryService interactiveQueryService;
    
    @GetMapping(path = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Map<String, Long>> analytics() {
        return Flux.interval(Duration.ofSeconds(1))
            .map(sequence -> {
                Map<String, Long> stringLongMap = new HashMap<>();
                
                // Query the Kafka Streams state store
                ReadOnlyWindowStore<String, Long> windowStore = 
                    interactiveQueryService.getQueryableStore(
                        "count-store", 
                        QueryableStoreTypes.windowStore()
                    );
                
                // Get data from last 5 seconds
                Instant now = Instant.now();
                Instant from = now.minusMillis(5000);
                
                KeyValueIterator<Windowed<String>, Long> fetchAll = 
                    windowStore.fetchAll(from, now);
                
                while (fetchAll.hasNext()) {
                    KeyValue<Windowed<String>, Long> next = fetchAll.next();
                    stringLongMap.put(next.key.key(), next.value);
                }
                
                return stringLongMap;
            });
    }
}
```

#### **7.2 Test the Analytics API:**

Open in browser:
```
http://localhost:8080/analytics
```

You should see **JSON data streaming every second**:
```json
data: {"P1":5,"P2":3}

data: {"P1":7,"P2":4}

data: {"P1":8,"P2":5}
```

---

### **Step 8: Create Real-Time Dashboard**

Finally, let's visualize the data with a live chart!

#### **8.1 Create `index.html` in `src/main/resources/static/`:**

```html
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <title>Analytics</title>
    <script src="https://cdnjs.cloudflare.com/ajax/libs/smoothie/1.34.0/smoothie.min.js"></script>
</head>
<body>
    <canvas id="chart2" width="600" height="400"></canvas>
    <script>
        var pages = ["P1", "P2"];
        var colors = [
            { sroke: 'rgba(0, 255, 0, 1)', fill: 'rgba(0, 255, 0, 0.2)' },
            { sroke: 'rgba(255, 0, 0, 1)', fill: 'rgba(255, 0, 0, 0.2)' }
        ];
        
        var courbe = [];
        var smoothieChart = new SmoothieChart({tooltip: true});
        smoothieChart.streamTo(document.getElementById("chart2"), 500);
        
        pages.forEach(function(v) {
            courbe[v] = new TimeSeries();
            smoothieChart.addTimeSeries(courbe[v], {
                strokeStyle: colors[pages.indexOf(v)].sroke,
                fillStyle: colors[pages.indexOf(v)].fill,
                lineWidth: 2
            });
        });
        
        var stockEventSource = new EventSource("/analytics");
        stockEventSource.addEventListener("message", function(event) {
            pages.forEach(function(v) {
                val = JSON.parse(event.data)[v];
                courbe[v].append(new Date().getTime(), val);
            });
        });
    </script>
</body>
</html>
```

#### **8.2 Open the Dashboard:**

```
http://localhost:8080/index.html
```

You should see a **real-time chart** with two lines (green for P1, red for P2) updating every second! 📈✨

---

![dashboard](images/dashboard.gif)


## 📁 Project Structure

```
event_driven_architecture/
├── src/main/java/ma/youhad/event_driven_architecture/
│   ├── consumers/
│   │   └── PageEventConsumer.java          # Consumes from topic_1
│   ├── controllers/
│   │   └── PageEventController.java        # REST API + Analytics endpoint
│   ├── events/
│   │   └── PageEvent.java                  # Event model (record)
│   ├── streams/
│   │   ├── models/
│   │   │   ├── DurationStats.java          # Aggregation model
│   │   │   └── PageStats.java              # Aggregation model
│   │   └── PageEventStreamProcessor.java   # Kafka Streams logic
│   ├── suppliers/
│   │   └── PageEventSupplier.java          # Auto-generates events
│   └── EventDrivenArchitectureApplication.java
├── src/main/resources/
│   ├── static/
│   │   └── index.html                      # Real-time dashboard
│   └── application.properties              # Configuration
├── docker-compose.yml                      # Kafka infrastructure
└── pom.xml                                 # Maven dependencies
```

---

## ⚙️ Configuration

### **application.properties**

```properties
spring.application.name=event_driven_architecture
server.port=8080

# Consumer binding (topic_1)
spring.cloud.stream.bindings.consumer-in-0.destination=topic_1

# Supplier binding (topic_2) - auto-generates every 200ms
spring.cloud.stream.bindings.supplier-out-0.destination=topic_2
spring.cloud.stream.bindings.supplier-out-0.producer.poller.fixed-delay=200

# Kafka Streams bindings (topic_2 → topic_3)
spring.cloud.stream.bindings.kStreamFunction-in-0.destination=topic_2
spring.cloud.stream.bindings.kStreamFunction-out-0.destination=topic_3

# Function definitions
spring.cloud.function.definition=consumer;supplier;kStreamFunction

# Kafka Streams configuration
spring.cloud.stream.kafka.streams.binder.configuration.commit.interval.ms=1000
```

---

## 🔧 Docker Compose Configuration

### **docker-compose.yml**

```yaml
version: '3'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.3.0
    container_name: youhad_zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  broker:
    image: confluentinc/cp-kafka:7.3.0
    container_name: youhad_broker
    ports:
      - "9092:9092"
    depends_on:
      - zookeeper
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092,PLAINTEXT_INTERNAL://broker:29092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
```

---

## 🎯 Key Concepts Demonstrated

### **1. Event Producer**
- REST API endpoint that publishes events to Kafka
- Uses `StreamBridge` for dynamic topic routing

### **2. Event Consumer**
- Functional programming style with `Consumer<T>`
- Processes events from Kafka topics

### **3. Event Supplier**
- Auto-generates events at fixed intervals (200ms)
- Uses `Supplier<T>` functional interface

### **4. Kafka Streams Processing**
- **Filtering:** Only processes events with duration > 100ms
- **Mapping:** Transforms events to key-value pairs
- **Grouping:** Groups events by page name
- **Windowing:** Creates 5-second tumbling windows
- **Aggregation:** Counts events per page in each window
- **Materialized State Store:** Stores results for querying

### **5. Interactive Queries**
- Queries Kafka Streams state store in real-time
- Uses `InteractiveQueryService` and `ReadOnlyWindowStore`

### **6. Server-Sent Events (SSE)**
- Streams data continuously to browser
- Uses Spring WebFlux `Flux` for reactive streaming

### **7. Real-Time Visualization**
- SmoothieChart.js for live chart updates
- Connects to SSE endpoint for automatic updates

---

## 📊 Data Flow

![data_flow](images/data_flow.png)

---

## 📚 Learning Resources

- [Spring Cloud Stream Documentation](https://spring.io/projects/spring-cloud-stream)
- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Kafka Streams Documentation](https://kafka.apache.org/documentation/streams/)
- [Spring WebFlux Guide](https://docs.spring.io/spring-framework/reference/web/webflux.html)

---

## 👨‍💻 Author

**Youhad**

Built as a learning project to demonstrate Event-Driven Architecture patterns with Spring Cloud Streams, Kafka, and Kafka Streams.

---

## 📝 License

This project is open source and available for educational purposes.

---

## 🎉 Conclusion

This project demonstrates a complete Event-Driven Architecture with:
- ✅ Real-time event streaming
- ✅ Stream processing and aggregation
- ✅ State management with Kafka Streams
- ✅ Interactive queries
- ✅ Live data visualization
- ✅ Reactive programming with WebFlux