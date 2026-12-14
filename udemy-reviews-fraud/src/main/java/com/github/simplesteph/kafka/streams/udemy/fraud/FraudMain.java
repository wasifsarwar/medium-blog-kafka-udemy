package com.github.simplesteph.kafka.streams.udemy.fraud;

import com.github.simplesteph.avro.udemy.Review;
import com.github.simplesteph.kafka.producer.udemy.AvroRecordTypes;
import com.typesafe.config.ConfigFactory;
import io.confluent.kafka.serializers.KafkaAvroSerializerConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Utils;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.KStream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Properties;

public class FraudMain {

    private Logger log = LoggerFactory.getLogger(FraudMain.class.getSimpleName());
    private AppConfig appConfig;

    public static void main(String[] args) {
        FraudMain fraudMain = new FraudMain();
        fraudMain.start();
    }

    FraudMain() {
        AvroRecordTypes.configure();
        appConfig = new AppConfig(ConfigFactory.load());
    }

    private void start() {
        Properties config = getKafkaStreamsConfig();
        KafkaStreams streams = new KafkaStreams(createTopology(config), config);
        streams.cleanUp();
        streams.start();
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
    }

    Properties getKafkaStreamsConfig(){
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, appConfig.getApplicationId());
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, appConfig.getBootstrapServers());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // we disable the cache to demonstrate all the "steps" involved in the transformation - not recommended in prod
        config.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, "0");

        // Exactly once processing!!
        config.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        config.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.LongSerde.class);
        config.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, SpecificAvroSerde.class.getName());
        config.put(KafkaAvroSerializerConfig.SCHEMA_REGISTRY_URL_CONFIG, appConfig.getSchemaRegistryUrl());

        return config;
    }

    Topology createTopology(Properties config){

        StreamsBuilder builder = new StreamsBuilder();

        KStream<Long, Review> reviews = builder.stream(appConfig.getSourceTopicName());
        reviews.to((key, review, context) -> {
            boolean valid = isValidReview(review);
            log.info("{}: {}", valid ? "Valid" : "Fraud", review.getId());
            return valid ? appConfig.getValidTopicName() : appConfig.getFraudTopicName();
        });
        return builder.build();
    }


    // this could very well be a check against a model that's been computed with machine learning
    // in this case we just do a quick hash to randomize the sample
    // and filter out 5% of the reviews randomly, but predictably (!)
    private boolean isValidReview(Review review) {
        try {
            int hash = Utils.toPositive(Utils.murmur2(review.toByteBuffer().array()));
            return  (hash % 100) >= 5; // 95 % of the reviews will be valid reviews
        } catch (IOException e) {
            return false;
        }
    }

}
