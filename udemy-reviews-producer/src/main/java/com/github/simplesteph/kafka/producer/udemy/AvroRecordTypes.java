package com.github.simplesteph.kafka.producer.udemy;

/** Configure Avro before the first generated record or serializer is initialized. */
public final class AvroRecordTypes {
    private AvroRecordTypes() {}

    public static void configure() {
        // Preserve an explicit deployment policy. Never enable arbitrary class loading.
        System.getProperties().putIfAbsent("org.apache.avro.SERIALIZABLE_CLASSES", String.join(",",
                "com.github.simplesteph.avro.udemy.Course",
                "com.github.simplesteph.avro.udemy.User",
                "com.github.simplesteph.avro.udemy.Review",
                "com.github.simplesteph.avro.udemy.CourseStatistic"));
    }
}
