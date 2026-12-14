package com.github.simplesteph.kafka.streams.udemy.aggregator;

import com.github.simplesteph.avro.udemy.Course;
import com.github.simplesteph.avro.udemy.CourseStatistic;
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

public class AggregatorTopologyTest {
    private Review review(long id, String rating, Instant created) {
        return Review.newBuilder().setId(id).setRating(rating).setCreated(created).setModified(created)
                .setUser(User.newBuilder().setId(1L).setTitle("Student").setName("Test").setDisplayName("Test").build())
                .setCourse(Course.newBuilder().setId(42L).setTitle("Kafka").setUrl("/kafka").build())
                .build();
    }

    @Test
    public void aggregatesLongTermAndRecentReviews() {
        AggregatorMain app = new AggregatorMain();
        Properties config = app.getKafkaStreamsConfig();
        String registry = "mock://aggregator-test";
        config.put("schema.registry.url", registry);
        try (TopologyTestDriver driver = new TopologyTestDriver(app.createTopology(config), config);
             SpecificAvroSerde<Review> reviews = new SpecificAvroSerde<>();
             SpecificAvroSerde<CourseStatistic> stats = new SpecificAvroSerde<>()) {
            reviews.configure(Map.of("schema.registry.url", registry), false);
            stats.configure(Map.of("schema.registry.url", registry), false);
            var input = driver.createInputTopic("udemy-reviews-valid", Serdes.Long().serializer(), reviews.serializer());
            var all = driver.createOutputTopic("long-term-stats", Serdes.String().deserializer(), stats.deserializer());
            var recent = driver.createOutputTopic("recent-stats", Serdes.String().deserializer(), stats.deserializer());
            Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
            input.pipeInput(1L, review(1L, "3.0", now.minus(100, ChronoUnit.DAYS)));
            input.pipeInput(2L, review(2L, "5.0", now));
            var latest = all.readKeyValuesToMap().get("42");
            assertEquals(2L, latest.getCountReviews());
            assertEquals(4.0, latest.getAverageRating(), 0.0);
            assertEquals(now, latest.getLastReviewTime());
            CourseStatistic current = recent.readKeyValuesToMap().get("42");
            assertEquals(1L, current.getCountReviews());
            assertEquals(5.0, current.getAverageRating(), 0.0);
        }
    }
}
