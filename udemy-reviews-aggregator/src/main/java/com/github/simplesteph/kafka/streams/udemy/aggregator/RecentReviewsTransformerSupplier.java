package com.github.simplesteph.kafka.streams.udemy.aggregator;

import com.github.simplesteph.avro.udemy.Review;
import org.apache.kafka.streams.processor.api.ProcessorSupplier;

public class RecentReviewsTransformerSupplier implements ProcessorSupplier<String, Review, String, Review> {

    private Long timeToKeepAReview;
    private String stateStoreName;

    public RecentReviewsTransformerSupplier(Long timeToKeepAReview, String stateStoreName){
        this.timeToKeepAReview = timeToKeepAReview;
        this.stateStoreName = stateStoreName;
    }

    @Override
    public RecentReviewsTransformer get() {
        return new RecentReviewsTransformer(timeToKeepAReview, stateStoreName);
    }
}
