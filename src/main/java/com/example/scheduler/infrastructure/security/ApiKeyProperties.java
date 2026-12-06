package com.example.scheduler.infrastructure.security;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

@ConfigurationProperties(prefix = "scheduler.security")
public class ApiKeyProperties {
	private Map<String, String> apiKeys = new LinkedHashMap<>();

	public Map<String, String> getApiKeys() {
		return apiKeys;
	}

	public void setApiKeys(Map<String, String> apiKeys) {
		this.apiKeys = apiKeys == null ? new LinkedHashMap<>() : new LinkedHashMap<>(apiKeys);
	}

	public void validate() {
		Set<String> configuredKeys = new HashSet<>();
		apiKeys.forEach((tenantId, apiKey) -> {
			if (tenantId == null || tenantId.isBlank() || tenantId.length() > 64) {
				throw new IllegalStateException("Configured API key tenant IDs must contain 1 to 64 characters");
			}
			if (apiKey == null || apiKey.isBlank()) {
				throw new IllegalStateException("Configured API keys must not be blank");
			}
			if (!configuredKeys.add(apiKey)) {
				throw new IllegalStateException("Each tenant must have a unique API key");
			}
		});
	}

	public Optional<String> findTenant(String candidateApiKey) {
		if (candidateApiKey == null || candidateApiKey.isBlank()) {
			return Optional.empty();
		}
		return apiKeys.entrySet().stream()
				.filter(entry -> MessageDigest.isEqual(candidateApiKey.getBytes(StandardCharsets.UTF_8),
						entry.getValue().getBytes(StandardCharsets.UTF_8)))
				.map(Map.Entry::getKey)
				.findFirst();
	}
}