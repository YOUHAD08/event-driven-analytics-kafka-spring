package ma.youhad.event_driven_architecture.streams.models;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
@AllArgsConstructor
public class PageStats {
    private long count;
    private long totalDuration;
    private long maxDuration;
    private long minDuration;


}
