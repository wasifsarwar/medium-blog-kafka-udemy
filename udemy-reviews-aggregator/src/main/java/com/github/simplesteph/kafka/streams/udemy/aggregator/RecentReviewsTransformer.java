package com.github.simplesteph.kafka.streams.udemy.aggregator;

import com.github.simplesteph.avro.udemy.Review;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.List;
import java.time.Duration;

public class RecentReviewsTransformer implements Processor<String, Review, String, Review> {

    private Logger log = LoggerFactory.getLogger(RecentReviewsTransformer.class.getSimpleName());

    private ProcessorContext<String, Review> context;
    private KeyValueStore<Long, Review> reviewStore;

    private Long timeToKeepAReview;
    private String stateStoreName;

    private Long minTimestampInStore = -1L;

    public RecentReviewsTransformer(Long timeToKeepAReview, String stateStoreName){
        this.timeToKeepAReview = timeToKeepAReview;
        this.stateStoreName = stateStoreName;
    }

    @Override
    public void init(ProcessorContext<String, Review> context) {
        // keep the processor context locally because we need it in punctuate() and commit()
        this.context = context;

        // call this processor's punctuate() method every 10 minutes to clean up for old data
        this.context.schedule(Duration.ofMinutes(10), PunctuationType.STREAM_TIME, this::punctuate);

        // retrieve the key-value store named "Counts"
        reviewStore = this.context.getStateStore(stateStoreName);
    }

    // we push new reviews as long as we haven't seen them yet, and that they're not too old.
    @Override
    public void process(Record<String, Review> record) {
        Review review = record.value();
        Long reviewId = review.getId();
        Long now = System.currentTimeMillis();
        if (reviewStore.get(reviewId) == null && !isReviewExpired(review, now, timeToKeepAReview)) {
            reviewStore.put(review.getId(), review);
            updateMinTimestamp(review);
            context.forward(record);
        }
    }

    private void updateMinTimestamp(Review review) {
        minTimestampInStore = Math.min(minTimestampInStore, review.getCreated().toEpochMilli());
    }

    // every punctuate we expire old reviews
    private void punctuate(long currentTime) {
        if (minTimestampInStore + timeToKeepAReview < currentTime && reviewStore.approximateNumEntries() > 0) {
            log.info("let's expire data!");
            // invalidate the min timestamp in store as we're going to re-compute it
            minTimestampInStore = System.currentTimeMillis();
            KeyValueIterator<Long, Review> it = reviewStore.all();
            List<Long> keysToRemove = new ArrayList<>();
            while (it.hasNext()) {
                KeyValue<Long, Review> next = it.next();
                Review review = next.value;
                Long courseId = review.getCourse().getId();
                if (isReviewExpired(review, currentTime, timeToKeepAReview)) {
                    Long reviewId = next.key;
                    keysToRemove.add(reviewId);
                    // we push an opposite review event to remove data from the average
                    Review reverseReview = reverseReview(review);
                    context.forward(new Record<>(courseId.toString(), reverseReview, currentTime));
                } else {
                    // update the min timestamp in store as we know the data is staying
                    updateMinTimestamp(review);
                }
            }
            it.close();
            for (Long key : keysToRemove) {
                reviewStore.delete(key);
            }
        }
    }

    private Boolean isReviewExpired(Review review, Long currentTime, Long maxTime) {
        return review.getCreated().toEpochMilli() + maxTime < currentTime;
    }

    private Review reverseReview(Review review) {
        return Review.newBuilder(review)
                .setRating("-" + review.getRating())
                .build();
    }

    @Override
    public void close() {
        // do nothing
    }

}
