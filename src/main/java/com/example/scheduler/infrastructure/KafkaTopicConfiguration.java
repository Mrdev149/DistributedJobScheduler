package com.example.scheduler.infrastructure;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.EnableKafkaRetryTopic;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
@EnableKafka
@EnableKafkaRetryTopic
@ConditionalOnProperty(name = "scheduler.kafka.enabled", havingValue = "true", matchIfMissing = true)
public class KafkaTopicConfiguration {
    @Bean
    NewTopic jobDueTopic(@Value("${scheduler.kafka.topic:job.due}") String topic) {
        return TopicBuilder.name(topic).partitions(3).replicas(1).build();
    }
}