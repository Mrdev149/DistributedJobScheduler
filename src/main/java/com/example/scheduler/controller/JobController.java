package com.example.scheduler.controller;

import com.example.scheduler.dto.CreateJobRequest;
import com.example.scheduler.dto.JobResponse;
import com.example.scheduler.dto.JobRunResponse;
import com.example.scheduler.service.JobService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.net.URI;
import java.util.List;

@RestController
@RequestMapping("/jobs")
@Validated
public class JobController {
	private final JobService jobService;

	public JobController(JobService jobService) {
		this.jobService = jobService;
	}

	@PostMapping
	public ResponseEntity<JobResponse> createJob(@Valid @RequestBody CreateJobRequest request) {
		JobResponse response = jobService.createJob(request);
		return ResponseEntity.created(URI.create("/jobs/" + response.id())).body(response);
	}

	@GetMapping("/{id}")
	public JobResponse getJob(@PathVariable long id) {
		return jobService.getJob(id);
	}

	@GetMapping
	public List<JobResponse> getJobs(@RequestParam @NotBlank String tenantId) {
		return jobService.getJobsByTenant(tenantId);
	}

	@PostMapping("/{id}/pause")
	public JobResponse pauseJob(@PathVariable long id) {
		return jobService.pauseJob(id);
	}

	@PostMapping("/{id}/resume")
	public JobResponse resumeJob(@PathVariable long id) {
		return jobService.resumeJob(id);
	}

	@DeleteMapping("/{id}")
	public ResponseEntity<Void> cancelJob(@PathVariable long id) {
		jobService.cancelJob(id);
		return ResponseEntity.noContent().build();
	}

	@GetMapping("/{id}/runs")
	public List<JobRunResponse> getJobRuns(@PathVariable long id) {
		return jobService.getJobRuns(id);
	}
}