package ma.youhad.event_driven_architecture.suppliers;

import ma.youhad.event_driven_architecture.events.PageEvent;
import org.springframework.context.annotation.Bean;
import org.springframework.stereotype.Component;

import java.util.Date;
import java.util.Random;
import java.util.function.Supplier;

@Component
public class PageEventSupplier {

    @Bean
    public Supplier<PageEvent> supplier(){
        return ()->{
            return new PageEvent(
                    Math.random()>0.5?"P1":"P2",
                    Math.random()>0.5?"U1":"U2",
                    new Date(),
                    10+new Random().nextInt(10000)
            );
        };
    }

}
