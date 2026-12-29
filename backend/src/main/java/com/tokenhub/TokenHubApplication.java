package com.tokenhub;

import org.mybatis.spring.annotation.MapperScan;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@MapperScan("com.tokenhub.mapper")
@SpringBootApplication
public class TokenHubApplication {

    public static void main(String[] args) {
        SpringApplication.run(TokenHubApplication.class, args);
    }

}


