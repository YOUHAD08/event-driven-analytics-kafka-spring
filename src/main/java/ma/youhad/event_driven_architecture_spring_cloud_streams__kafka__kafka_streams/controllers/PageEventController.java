package ma.youhad.event_driven_architecture_spring_cloud_streams__kafka__kafka_streams.controllers;

import ma.youhad.event_driven_architecture_spring_cloud_streams__kafka__kafka_streams.events.PageEvent;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cloud.stream.function.StreamBridge;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Date;
import java.util.Random;

@RestController
public class PageEventController {
    @Autowired
    private StreamBridge streamBridge;
    @GetMapping("/publish")
    public PageEvent publish(String name,String topic) {
        PageEvent pageEvent = new PageEvent(name,Math.random()>0.5?"U1":"U2",new Date(),new Random().nextInt(1000));
        streamBridge.send(topic,pageEvent);
        return pageEvent;
    }
}
