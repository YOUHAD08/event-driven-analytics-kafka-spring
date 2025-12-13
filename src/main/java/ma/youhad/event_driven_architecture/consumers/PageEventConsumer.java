package ma.youhad.event_driven_architecture.consumers;

import ma.youhad.event_driven_architecture.events.PageEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;

import java.util.function.Consumer;


@Configuration
public class PageEventConsumer {

    @Bean
    public Consumer<PageEvent> consumer(){
        return (input) ->{
            System.out.println("------ Received PageEvent ------");
            System.out.println(input.toString());
            System.out.println("---------------------------------");

        };
    }
}
