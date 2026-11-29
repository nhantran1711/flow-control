package io.flowcontrol;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/** Starts the FlowControl server: Spring finds and wires up every component in this package and below. */
@SpringBootApplication
public class FlowControlApplication {

    public static void main(String[] args) {
        SpringApplication.run(FlowControlApplication.class, args);
    }
}
