package ma.youhad.event_driven_architecture.streams.models;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
@AllArgsConstructor
public class DurationStats {
    private long sum;
    private long count;

    public DurationStats() {
        this.sum = 0;
        this.count = 0;
    }
    public double getAverage() {
        return count == 0 ? 0 : (double) sum / count;
    }
}