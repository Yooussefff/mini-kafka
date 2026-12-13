package com.minikafka.broker.api;

import com.minikafka.broker.exception.*;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler({TopicNotFoundException.class, PartitionNotFoundException.class})
    public ProblemDetail handleTopicNotFound(RuntimeException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, e.getMessage());
    }

    @ExceptionHandler(TopicAlreadyExistsException.class)
    public ProblemDetail handleTopicAlreadyExists(TopicAlreadyExistsException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.CONFLICT, e.getMessage());
    }

    @ExceptionHandler({OffsetOutOfRangeException.class, IllegalArgumentException.class,
            InvalidTopicNameException.class, InvalidTopicConfigException.class})
    public ProblemDetail handleBadRequest(RuntimeException e) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, e.getMessage());
    }

}