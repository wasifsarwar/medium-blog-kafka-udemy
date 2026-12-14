package com.simplesteph.github.kafka.producer.udemy.client;

import com.github.simplesteph.avro.udemy.Course;
import com.github.simplesteph.avro.udemy.Review;
import com.github.simplesteph.kafka.producer.udemy.AvroRecordTypes;
import com.github.simplesteph.avro.udemy.User;
import com.github.simplesteph.kafka.producer.udemy.client.UdemyRESTClient;
import com.github.simplesteph.kafka.producer.udemy.model.ReviewApiResponse;
import com.sun.net.httpserver.HttpServer;
import org.json.JSONArray;
import org.json.JSONObject;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

public class UdemyRESTClientTest {

    private UdemyRESTClient udemyRESTClient;

    private HttpServer server;

    @Before
    public void setUp() throws IOException {
        AvroRecordTypes.configure();
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/reviews", exchange -> {
            String query = exchange.getRequestURI().getRawQuery();
            if (exchange.getRequestURI().getPath().equals("/reviews")) {
                exchange.getResponseHeaders().set("Location", "/reviews/?" + query);
                exchange.sendResponseHeaders(301, -1);
                exchange.close();
                return;
            }
            int page = Integer.parseInt(query.split("&")[0].split("=")[1]);
            int size = Integer.parseInt(query.split("&")[1].split("=")[1]);
            JSONArray results = new JSONArray();
            for (int i = 0; i < size; i++) {
                int id = 9 - (page - 1) * size - i;
                String timestamp = Instant.ofEpochSecond(id).toString();
                results.put(new JSONObject().put("id", id).put("content", "Good")
                        .put("rating", 4.0).put("created", timestamp).put("modified", timestamp)
                        .put("user", new JSONObject().put("id", 1).put("name", "Reviewer")
                                .put("display_name", "Reviewer").put("title", "Student"))
                        .put("course", new JSONObject().put("id", 2).put("title", "Kafka")
                                .put("url", "/kafka/")));
            }
            byte[] response = new JSONObject().put("count", 9).put("next", "next")
                    .put("previous", "previous").put("results", results).toString()
                    .getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            try (var stream = exchange.getResponseBody()) {
                stream.write(response);
            }
        });
        server.start();
        udemyRESTClient = new UdemyRESTClient(
                URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/reviews"), 3);
    }

    @After
    public void tearDown() {
        server.stop(0);
    }

    @Test
    public void followsCanonicalRedirectAndSortsResults() throws IOException {
        ReviewApiResponse response = udemyRESTClient.reviewApi( 3, 2);
        assertEquals(Integer.valueOf(9), response.getCount());
        assertTrue(response.getNext() != null);
        assertTrue(response.getPrevious() != null);
        List<Review> reviews = response.getReviewList();
        assertEquals(3, reviews.size());
        assertEquals(4L, reviews.get(0).getId());
        // here we test the sort order
        assertTrue(reviews.get(0).getCreated().isBefore(reviews.get(1).getCreated()));
    }

    @Test
    public void canParseReviewJson() throws IOException {
        JSONObject json = new JSONObject("{\n" +
                "\"_class\": \"course_review\",\n" +
                "\"id\": 6225498,\n" +
                "\"title\": \"\",\n" +
                "\"content\": \"\",\n" +
                "\"rating\": 4.0,\n" +
                "\"created\": \"2017-03-30T20:13:54Z\",\n" +
                "\"modified\": \"2017-03-31T21:23:04Z\",\n" +
                "\"user\": {\n" +
                "\"_class\": \"user\",\n" +
                "\"id\": 30105149,\n" +
                "\"title\": \"Renato Dias Santana\",\n" +
                "\"name\": \"Renato Dias\",\n" +
                "\"display_name\": \"Renato Dias Santana\"\n" +
                "},\n" +
                "\"course\": {\n" +
                "\"_class\": \"course\",\n" +
                "\"id\": 1075642,\n" +
                "\"title\": \"Apache Kafka Series - Learn Apache Kafka for Beginners\",\n" +
                "\"url\": \"/apache-kafka-series-kafka-from-beginner-to-intermediate/\"\n" +
                "}\n" +
                "}");

        Review review = udemyRESTClient.jsonToReview(json);
        assertTrue(review.getId() == 6225498L);
        assertEquals(review.getTitle(), "");
        assertEquals(review.getContent(), "");
        assertEquals(review.getRating(), "4.0");
        assertEquals(review.getCreated(), Instant.parse("2017-03-30T20:13:54Z"));
        assertEquals(review.getModified(), Instant.parse("2017-03-31T21:23:04Z"));
        assertNotNull(review.getUser());
        assertEquals(review, Review.fromByteBuffer(review.toByteBuffer()));
    }

    @Test
    public void canParseUserJson(){
        JSONObject json = new JSONObject("{\n" +
                "\"_class\": \"user\",\n" +
                "\"id\": 30660398,\n" +
                "\"title\": \"Tintu Pathrose\",\n" +
                "\"name\": \"Tintu\",\n" +
                "\"display_name\": \"Tintu Pathrose\"\n" +
                "}");

        User user = udemyRESTClient.jsonToUser(json);
        assertEquals(user.getDisplayName(), "Tintu Pathrose");
        assertEquals(30660398L, user.getId());
        assertEquals(user.getName(), "Tintu");
        assertEquals(user.getTitle(), "Tintu Pathrose");
    }

    @Test
    public void canParseCourseJson(){
        JSONObject json = new JSONObject("{\n" +
                "\"_class\": \"course\",\n" +
                "\"id\": 1075642,\n" +
                "\"title\": \"Apache Kafka Series - Learn Apache Kafka for Beginners\",\n" +
                "\"url\": \"/apache-kafka-series-kafka-from-beginner-to-intermediate/\"\n" +
                "}");

        Course course = udemyRESTClient.jsonToCourse(json);
        assertEquals(1075642L, course.getId());
        assertEquals(course.getTitle(), "Apache Kafka Series - Learn Apache Kafka for Beginners");
        assertEquals(course.getUrl(), "/apache-kafka-series-kafka-from-beginner-to-intermediate/");
    }

    @Test
    public void twoApiCallsReturnTwoDifferentSetsOfResults() throws IOException {
        List<Review> reviews1 = udemyRESTClient.getNextReviews();
        List<Review> reviews2 = udemyRESTClient.getNextReviews();
        // the first review of the new batch is after the last review of the old batch
        assertTrue(reviews2.get(0).getCreated().isAfter(reviews1.get(reviews1.size() - 1).getCreated()));
    }
}
