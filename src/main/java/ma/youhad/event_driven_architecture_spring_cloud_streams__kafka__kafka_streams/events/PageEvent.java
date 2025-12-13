package ma.youhad.event_driven_architecture_spring_cloud_streams__kafka__kafka_streams.events;

import java.util.Date;

public record PageEvent(String name, String user, Date date, long duration) {
}
