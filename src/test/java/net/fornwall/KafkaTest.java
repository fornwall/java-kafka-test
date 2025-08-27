package net.fornwall;


import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.kafka.KafkaContainer;

import java.text.SimpleDateFormat;
import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.Map;
import java.util.Set;

public class KafkaTest {

    @Test
    void test() throws InterruptedException {
        var kafka = new KafkaContainer("apache/kafka-native:3.8.0");
        //var kafka = new ConfluentKafkaContainer("confluentinc/cp-kafka:7.4.0");

        kafka.start();

        System.out.println(kafka.getBootstrapServers());

        final var topic = "my-first-topic";

        var producerThread = new Thread(() -> {
            try {
                runProducer(topic, kafka.getBootstrapServers());
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        });
        producerThread.start();

        runConsumer(topic, kafka.getBootstrapServers());
    }

    void runProducer(String topic, String bootstrapServers) throws InterruptedException {
        final Map<String, Object> config =
                Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                        bootstrapServers,
                        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                        StringSerializer.class.getName(),
                        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                        StringSerializer.class.getName());

        try (var producer = new KafkaProducer<String, String>(config)) {
            int messageCount = 0;
            while (true) {
                producer.send(new ProducerRecord<>(topic, "myKey", "message:" + messageCount));
                messageCount++;
                //System.out.println("[sender] Sent message");
                Thread.sleep(10);
            }
        }
    }

    void runConsumer(String topic, String bootstrapServers) {
        final Map<String, Object> config =
                Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName(),
                        ConsumerConfig.GROUP_ID_CONFIG, "my-first-consumer",
                        "fetch.min.bytes", 10_000_000,
                        "fetch.max.wait.ms", 10_000,
                        "max.poll.records", 10_000,
                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"
                );

        var dateFormat = new SimpleDateFormat("HH:mm:ss:SSS");
        try (var consumer = new KafkaConsumer<String, String>(config)) {
            consumer.subscribe(Set.of(topic));

            while (true) {
                final var records = consumer.poll(Duration.ofSeconds(10));
                System.out.println("[receiver] " + dateFormat.format(Date.from(Instant.now())) + " Received " + records.count() + " records");
                for (var record : records) {
                    //System.out.format("[receiver] Got record with value %s%n", record.value());
                }
            }
        }
    }

}
