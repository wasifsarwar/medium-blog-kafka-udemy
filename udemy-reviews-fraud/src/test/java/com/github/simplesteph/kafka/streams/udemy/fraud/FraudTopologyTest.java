package com.github.simplesteph.kafka.streams.udemy.fraud;

import com.github.simplesteph.avro.udemy.Course;
import com.github.simplesteph.avro.udemy.Review;
import com.github.simplesteph.avro.udemy.User;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.Test;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.Properties;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class FraudTopologyTest {
    private Review review(long id, String rating, Instant created) {
        return Review.newBuilder().setId(id).setRating(rating).setCreated(created).setModified(created)
                .setUser(User.newBuilder().setId(1L).setTitle("Student").setName("Test").setDisplayName("Test").build())
                .setCourse(Course.newBuilder().setId(42L).setTitle("Kafka").setUrl("/kafka").build())
                .build();
    }

    @Test
    public void routesEachReviewToExactlyOneTopic() {
        FraudMain app = new FraudMain();
        Properties config = app.getKafkaStreamsConfig();
        String registry = "mock://fraud-test";
        config.put("schema.registry.url", registry);
        try (TopologyTestDriver driver = new TopologyTestDriver(app.createTopology(config), config);
             SpecificAvroSerde<Review> reviews = new SpecificAvroSerde<>()) {
            reviews.configure(Map.of("schema.registry.url", registry), false);
            var input = driver.createInputTopic("udemy-reviews", Serdes.Long().serializer(), reviews.serializer());
            var valid = driver.createOutputTopic("udemy-reviews-valid", Serdes.Long().deserializer(), reviews.deserializer());
            var fraud = driver.createOutputTopic("udemy-reviews-fraud", Serdes.Long().deserializer(), reviews.deserializer());
            for (long id = 1; id <= 200; id++) {
                input.pipeInput((Long) null, review(id, "4.5", Instant.EPOCH));
            }
            var accepted = valid.readValuesToList();
            var rejected = fraud.readValuesToList();
            assertTrue(!accepted.isEmpty() && !rejected.isEmpty());
            assertEquals(200, accepted.size() + rejected.size());
            assertEquals(200L, java.util.stream.Stream.concat(accepted.stream(), rejected.stream())
                    .map(Review::getId).distinct().count());
        }
    }
}
