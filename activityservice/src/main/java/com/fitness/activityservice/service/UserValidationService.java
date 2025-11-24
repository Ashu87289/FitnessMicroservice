package com.fitness.activityservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.reactive.function.client.WebClientResponseException;
import reactor.util.retry.Retry;

import java.time.Duration;

@Service
@RequiredArgsConstructor
@Slf4j
public class UserValidationService {

    private final WebClient userServiceWebClient;

    public boolean validateUser(String userId){
        log.info("Calling User Validation API for User Id : " + userId);
        try {
            Boolean result = Boolean.TRUE.equals(userServiceWebClient.get()
                    .uri("http://USER-SERVICE/api/users/{userId}/validate", userId)
                    .retrieve()
                    .onStatus(status -> status.is4xxClientError() || status.is5xxServerError(), clientResponse -> {
                        log.error("Received error status: {}", clientResponse.statusCode());
                        return clientResponse.createException();
                    })
                    .bodyToMono(Boolean.class)
                    .doOnNext(response -> log.info("User validation response: {}", response))
                    .doOnError(error -> log.error("Error during WebClient call", error))
                    .retryWhen(Retry.fixedDelay(3, Duration.ofSeconds(1)))
                    .block());

            return Boolean.TRUE.equals(result);
        } catch (WebClientResponseException e){
            if(e.getStatusCode() == HttpStatus.NOT_FOUND){
                throw new RuntimeException("User Not Found : " + userId);
            } else if(e.getStatusCode() == HttpStatus.BAD_REQUEST){
                throw new RuntimeException("Invalid Request : " + userId);
            } else{
                return false;
            }
        }
    }
}
