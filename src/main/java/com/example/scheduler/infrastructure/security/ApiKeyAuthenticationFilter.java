package com.example.scheduler.infrastructure.security;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.List;

public class ApiKeyAuthenticationFilter extends OncePerRequestFilter {
	private static final String API_KEY_HEADER = "X-API-Key";

	private final ApiKeyProperties apiKeyProperties;
	private final AuthenticationEntryPoint authenticationEntryPoint;

	public ApiKeyAuthenticationFilter(ApiKeyProperties apiKeyProperties,
			AuthenticationEntryPoint authenticationEntryPoint) {
		this.apiKeyProperties = apiKeyProperties;
		this.authenticationEntryPoint = authenticationEntryPoint;
		this.apiKeyProperties.validate();
	}

	@Override
	protected boolean shouldNotFilter(HttpServletRequest request) {
		String path = request.getRequestURI();
		String contextPath = request.getContextPath();
		if (path.startsWith(contextPath)) {
			path = path.substring(contextPath.length());
		}
		return path.startsWith("/test/") || path.equals("/actuator/health");
	}

	@Override
	protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
			throws ServletException, IOException {
		String apiKey = request.getHeader(API_KEY_HEADER);
		var tenantId = apiKeyProperties.findTenant(apiKey);
		if (tenantId.isEmpty()) {
			authenticationEntryPoint.commence(request, response,
					new BadCredentialsException("A valid X-API-Key header is required"));
			return;
		}

		SecurityContext context = SecurityContextHolder.createEmptyContext();
		context.setAuthentication(UsernamePasswordAuthenticationToken.authenticated(
				tenantId.get(), null, List.of()));
		SecurityContextHolder.setContext(context);
		filterChain.doFilter(request, response);
	}
}