package com.example.scheduler.exception;

import com.example.scheduler.dto.ErrorResponse;
import jakarta.validation.ConstraintViolationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.servlet.resource.NoResourceFoundException;

import java.time.Instant;

@RestControllerAdvice
public class GlobalExceptionHandler {
	private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

	@ExceptionHandler(RateLimitExceededException.class)
	public ResponseEntity<ErrorResponse> handleRateLimitExceeded(RateLimitExceededException exception) {
		return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
				.header(HttpHeaders.RETRY_AFTER, Long.toString(exception.getRetryAfterSeconds()))
				.body(new ErrorResponse(HttpStatus.TOO_MANY_REQUESTS.value(), exception.getMessage(), Instant.now()));
	}

	@ExceptionHandler({InvalidJobRequestException.class, HttpMessageNotReadableException.class,
			MethodArgumentNotValidException.class, ConstraintViolationException.class})
	public ResponseEntity<ErrorResponse> handleBadRequest(Exception exception) {
		String message = exception instanceof InvalidJobRequestException
				? exception.getMessage()
				: "Request validation failed";
		return error(HttpStatus.BAD_REQUEST, message);
	}

	@ExceptionHandler(ResourceNotFoundException.class)
	public ResponseEntity<ErrorResponse> handleNotFound(ResourceNotFoundException exception) {
		return error(HttpStatus.NOT_FOUND, exception.getMessage());
	}

	@ExceptionHandler(NoResourceFoundException.class)
	public ResponseEntity<ErrorResponse> handleNoResourceFound(NoResourceFoundException exception) {
		return error(HttpStatus.NOT_FOUND, "The requested resource was not found");
	}

	@ExceptionHandler({ConflictException.class, DataIntegrityViolationException.class})
	public ResponseEntity<ErrorResponse> handleConflict(Exception exception) {
		String message = exception instanceof ConflictException
				? exception.getMessage()
				: "The request conflicts with the current resource state";
		return error(HttpStatus.CONFLICT, message);
	}

	@ExceptionHandler(Exception.class)
	public ResponseEntity<ErrorResponse> handleUnexpectedError(Exception exception) {
		log.error("Unexpected error", exception);
		return error(HttpStatus.INTERNAL_SERVER_ERROR, "An unexpected error occurred");
	}

	private ResponseEntity<ErrorResponse> error(HttpStatus status, String message) {
		return ResponseEntity.status(status)
				.body(new ErrorResponse(status.value(), message, Instant.now()));
	}
}