package com.github.simplesteph.kafka.producer.udemy.client;

import com.github.simplesteph.avro.udemy.Course;
import com.github.simplesteph.avro.udemy.Review;
import com.github.simplesteph.avro.udemy.User;
import com.github.simplesteph.kafka.producer.udemy.model.ReviewApiResponse;
import org.json.JSONArray;
import org.json.JSONObject;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

public class UdemyRESTClient {

    private final HttpClient client = HttpClient.newBuilder()
            .followRedirects(HttpClient.Redirect.NORMAL)
            .connectTimeout(Duration.ofSeconds(10)).build();
    private final URI endpoint;
    private final int pageSize;
    private Integer nextPage;

    public UdemyRESTClient(String courseId, Integer pageSize) {
        this(URI.create("https://www.udemy.com/api-2.0/courses/" + courseId + "/reviews"), pageSize);
    }

    public UdemyRESTClient(URI endpoint, int pageSize) {
        this.endpoint = endpoint;
        this.pageSize = pageSize;
    }

    private void init() throws IOException {
        int count = reviewApi(1, 1).getCount();
        nextPage = (count + pageSize - 1) / pageSize;
    }

    public List<Review> getNextReviews() throws IOException {
        if (nextPage == null) init();
        if (nextPage >= 1) {
            List<Review> result = reviewApi(pageSize, nextPage).getReviewList();
            nextPage -= 1;
            return result;
        } else {
            return Collections.emptyList();
        }
    }

    public ReviewApiResponse reviewApi(Integer pageSize, Integer page) throws IOException {
        URI url = URI.create(endpoint + "?page=" + page + "&page_size=" + pageSize
                + "&fields%5Bcourse_review%5D=%40default%2Ccourse");
        HttpRequest request = HttpRequest.newBuilder(url).timeout(Duration.ofSeconds(30)).build();
        try {
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new IOException("Udemy API returned HTTP " + response.statusCode());
            }
            JSONObject body = new JSONObject(response.body());
            return new ReviewApiResponse(body.getInt("count"), body.optString("next"),
                    body.optString("previous"), convertResults(body.getJSONArray("results")));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Review request interrupted", e);
        }
    }

    public List<Review> convertResults(JSONArray resultsJsonArray) {
        List<Review> results = new ArrayList<>();
        for (int i = 0; i < resultsJsonArray.length(); i++) {
            JSONObject reviewJson = resultsJsonArray.getJSONObject(i);
            Review review = jsonToReview(reviewJson);
            results.add(review);
        }
        results.sort(Comparator.comparing(Review::getCreated));
        return results;
    }

    public Review jsonToReview(JSONObject reviewJson) {
        Review.Builder reviewBuilder = Review.newBuilder();
        reviewBuilder.setContent(reviewJson.getString("content"));
        reviewBuilder.setId(reviewJson.getLong("id"));
        reviewBuilder.setRating(reviewJson.getBigDecimal("rating").toPlainString());
        reviewBuilder.setTitle(reviewJson.getString("content"));
        reviewBuilder.setCreated(Instant.parse(reviewJson.getString("created")));
        reviewBuilder.setModified(Instant.parse(reviewJson.getString("modified")));
        reviewBuilder.setUser(jsonToUser(reviewJson.getJSONObject("user")));
        reviewBuilder.setCourse(jsonToCourse(reviewJson.getJSONObject("course")));
        return reviewBuilder.build();
    }

    public User jsonToUser(JSONObject userJson) {
        User.Builder userBuilder = User.newBuilder();
        userBuilder.setDisplayName(userJson.getString("display_name"));
        userBuilder.setName(userJson.getString("name"));
        userBuilder.setId(userJson.getLong("id"));
        userBuilder.setTitle(userJson.getString("title"));
        return userBuilder.build();
    }

    public Course jsonToCourse(JSONObject courseJson) {
        Course.Builder courseBuilder = Course.newBuilder();
        courseBuilder.setId(courseJson.getLong("id"));
        courseBuilder.setTitle(courseJson.getString("title"));
        courseBuilder.setUrl(courseJson.getString("url"));
        return courseBuilder.build();
    }

}
