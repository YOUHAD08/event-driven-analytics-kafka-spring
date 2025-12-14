package ma.youhad.event_driven_architecture.streams;

import ma.youhad.event_driven_architecture.events.PageEvent;
import ma.youhad.event_driven_architecture.streams.models.DurationStats;
import ma.youhad.event_driven_architecture.streams.models.PageStats;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.kstream.*;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.function.Function;

@Component
public class PageEventStreamProcessor {
    @Bean
    public Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamFunction(){
        return (stream)->
                stream
                        .filter((k,v)->v.duration()>100)
                        .map((k,v)->new KeyValue<>(v.name(), v.duration()))
                        .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
                        .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5)))
//                        .aggregate(
//                                () -> 0L,  // Initial value (accumulator starts at 0)
//                                (key, newValue, aggregate) -> aggregate + newValue,  // Add new duration to sum
//                                Materialized.as("duration-sum-store")
//                        )
//                        .aggregate(
//                                DurationStats::new,  // Initial: sum=0, count=0
//                                (key, event, stats) -> {
//                                    stats.setSum(stats.getSum() + event);
//                                    stats.setCount(stats.getCount() + 1);
//                                    return stats;
//                                },
//                                Materialized.as("duration-stats-store")
//                        )
//                        .aggregate(
//                                () -> new PageStats(0, 0, 0, Long.MAX_VALUE),  // Initial values
//                                (key, event, stats) -> {
//                                    stats.setCount(stats.getCount() + 1);
//                                    stats.setTotalDuration(stats.getTotalDuration() + event);
//                                    stats.setMaxDuration(Math.max(stats.getMaxDuration(), event));
//                                    stats.setMinDuration(Math.min(stats.getMinDuration(), event));
//                                    return stats;
//                                },
//                                Materialized.as("page-stats-store")
//                        )
                        .count(Materialized.as("count-store"))
                        .toStream()
                        .map((k,v)->new KeyValue<>(k.key(), v))
                ;

    }
}
