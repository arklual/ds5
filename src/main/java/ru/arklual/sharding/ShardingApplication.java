package ru.arklual.sharding;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import ru.arklual.sharding.node.ShardNodeApplication;
import ru.arklual.sharding.router.RouterApplication;

import java.util.Arrays;

@SpringBootApplication
public class ShardingApplication {

    public static void main(String[] args) {
        if (args.length > 0) {
            String mode = args[0];
            String[] rest = Arrays.copyOfRange(args, 1, args.length);
            switch (mode) {
                case "node" -> {
                    ShardNodeApplication.main(rest);
                    return;
                }
                case "router" -> {
                    RouterApplication.main(rest);
                    return;
                }
                case "cli" -> {
                    SpringApplication.run(ShardingApplication.class, rest);
                    return;
                }
                default -> {}
            }
        }
        SpringApplication.run(ShardingApplication.class, args);
    }
}
