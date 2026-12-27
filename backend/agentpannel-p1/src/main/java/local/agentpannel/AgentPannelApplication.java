package local.agentpannel;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class AgentPannelApplication {
    public static void main(String[] args) {
        SpringApplication.run(AgentPannelApplication.class, args);
    }
}
