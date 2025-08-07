package com.training.kafka.orderconsumer.customdeserializer;

import java.io.IOException;

import org.apache.kafka.common.serialization.Deserializer;

import com.fasterxml.jackson.core.exc.StreamReadException;
import com.fasterxml.jackson.databind.DatabindException;
import com.fasterxml.jackson.databind.ObjectMapper;

public class OrderDeserializer implements Deserializer<Order>{

	@Override
	public Order deserialize(String topic, byte[] data) {
		Order order=null;
		ObjectMapper objectMapper=new  ObjectMapper();
		try {
			order=objectMapper.readValue(data, Order.class);
		} catch (StreamReadException e) {
			
			e.printStackTrace();
		} catch (DatabindException e) {
			
			e.printStackTrace();
		} catch (IOException e) {
			
			e.printStackTrace();
		}
		
		return order;
	}
	

	

}
