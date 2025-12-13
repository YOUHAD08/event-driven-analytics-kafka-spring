package ma.youhad.event_driven_architecture.consumers;

import ma.youhad.event_driven_architecture.events.PageEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.util.function.Consumer;


@Component
public class PageEventService {

    @Bean
    public Consumer<PageEvent> pageEventConsumer(){
        return (input) ->{
            System.out.println("------ Received PageEvent ------");
            System.out.println(input.toString());
            System.out.println("---------------------------------");

        };
    }
}
