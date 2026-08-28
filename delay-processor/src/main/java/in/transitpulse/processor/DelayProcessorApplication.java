package in.transitpulse.processor;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@SpringBootApplication
@ConfigurationPropertiesScan
@EnableKafkaStreams
public class DelayProcessorApplication {

    public static void main(String[] args) {
        SpringApplication.run(DelayProcessorApplication.class, args);
    }
}
