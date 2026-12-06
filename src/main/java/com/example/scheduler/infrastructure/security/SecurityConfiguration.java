package com.example.scheduler.infrastructure.security;

import com.example.scheduler.dto.ErrorResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.core.AuthenticationException;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.AnonymousAuthenticationFilter;
import org.springframework.security.web.context.NullSecurityContextRepository;

import java.io.IOException;
import java.time.Instant;

@Configuration
@EnableConfigurationProperties(ApiKeyProperties.class)
public class SecurityConfiguration {
	@Bean
	SecurityFilterChain apiSecurityFilterChain(HttpSecurity http, ApiKeyProperties apiKeyProperties,
			ObjectMapper objectMapper) throws Exception {
		AuthenticationEntryPoint authenticationEntryPoint = (request, response, exception) ->
				writeUnauthorizedResponse(response, objectMapper, exception);

		return http
				.csrf(AbstractHttpConfigurer::disable)
				.formLogin(AbstractHttpConfigurer::disable)
				.httpBasic(AbstractHttpConfigurer::disable)
				.requestCache(AbstractHttpConfigurer::disable)
				.securityContext(context -> context.securityContextRepository(new NullSecurityContextRepository()))
				.sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
				.exceptionHandling(exception -> exception.authenticationEntryPoint(authenticationEntryPoint))
				.authorizeHttpRequests(requests -> requests
						.requestMatchers("/test/**", "/actuator/health").permitAll()
						.anyRequest().authenticated())
				.addFilterBefore(new ApiKeyAuthenticationFilter(apiKeyProperties, authenticationEntryPoint),
						AnonymousAuthenticationFilter.class)
				.build();
	}

	private static void writeUnauthorizedResponse(HttpServletResponse response, ObjectMapper objectMapper,
			AuthenticationException exception) throws IOException {
		response.setStatus(HttpStatus.UNAUTHORIZED.value());
		response.setContentType(MediaType.APPLICATION_JSON_VALUE);
		objectMapper.writeValue(response.getOutputStream(), new ErrorResponse(HttpStatus.UNAUTHORIZED.value(),
				"A valid X-API-Key header is required", Instant.now()));
	}
}