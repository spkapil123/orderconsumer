package com.training.kafka.orderconsumer.customdeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;

public class OrderConsumer {

	public static void main(String[] args) {
		Properties props = new Properties();
		props.setProperty("bootstrap.servers", "localhost:9092");
		props.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
		props.setProperty("value.deserializer", OrderDeserializer.class.getName());
		props.setProperty("group.id", "OrderGroup");
		
		KafkaConsumer<String, Order> consumer = new KafkaConsumer<String, Order>(props);
		consumer.subscribe(Collections.singletonList("OrderCSTopic"));
		
		ConsumerRecords<String, Order> orders=consumer.poll(Duration.ofSeconds(100));
		for(ConsumerRecord<String, Order> order : orders) {
			System.out.println("Customer Name: "+ order.value().getCustomerName());
			System.out.println("Product Name: "+ order.value().getProduct());
			System.out.println("Quantity: "+order.value().getQuantity());
		}
		consumer.close();
	}

}
