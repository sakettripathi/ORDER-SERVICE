package com.microservices.orderservice.service;

import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.reactive.function.client.WebClient;
import org.springframework.web.util.UriComponentsBuilder;

import com.microservices.orderservice.dto.InventoryResponse;
import com.microservices.orderservice.dto.OrderLineItemsDto;
import com.microservices.orderservice.dto.OrderRequest;
import com.microservices.orderservice.event.OrderPlacedEvent;
import com.microservices.orderservice.model.Order;
import com.microservices.orderservice.model.OrderLineItems;
import com.microservices.orderservice.repository.OrderRepository;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import jakarta.servlet.http.HttpServletRequest;
import lombok.RequiredArgsConstructor;

@Service
@RequiredArgsConstructor
@Transactional
public class OrderService {
	
	private final OrderRepository orderRepository;
	private final WebClient.Builder webClientBuilder;
	private final RestTemplate restTemplate;
	private final KafkaTemplate<String, OrderPlacedEvent> kafkaTemplate;
	
	//@CircuitBreaker(name = "inventory", fallbackMethod = "fallBackMethod")
	public String placeOrder(OrderRequest orderRequest, HttpServletRequest request) {
		Order order = new Order();
		order.setOrderNumber(UUID.randomUUID().toString());
		List<OrderLineItems> orderLineItems = orderRequest.getOrderLineItemsDtoList()
				.stream()
				.map(this::mapToDto).toList();
		
		List<String> skuCodes = orderLineItems.stream()
					.map(OrderLineItems::getSkuCode)
					.toList();
		String token = request.getHeader("Authorization");
		//Call Inventory Service, and place order if product is in stock
		// Instead of using hard code URI provide the dynamic URI because order service is running on multiple instances
		
//		InventoryResponse[] inventoryResponseArray = webClient
//			    .get()
//			    .uri("http://localhost:8082/api/inventory", 
//			    		UriBuilder -> UriBuilder.queryParam("skuCode", skuCodes).build())
//			    .retrieve()
//			    .bodyToMono(InventoryResponse[].class)
//			    .block();
		
		//Call inventory services 
		//inventory service is running on http://localhost:<random port>/api/inventory"
		
		
		//Calling inventory service by using rest template
//		 URI uri = UriComponentsBuilder.fromHttpUrl("http://inventory-service/api/inventory")
//	                .queryParam("skuCode", skuCodes)
//	                .build()
//	                .toUri();
//		 
//		 HttpHeaders headers = new HttpHeaders();
//		 headers.add("Authorization", token);
//		 
//		 HttpEntity<Void> requestEntity = new HttpEntity<>(headers);
//		 
//	     ResponseEntity<List<InventoryResponse>> response = restTemplate.exchange(
//	             uri,
//	             HttpMethod.GET,
//	             requestEntity,
//	             new ParameterizedTypeReference<List<InventoryResponse>>() {}
//	      );
		 
		//Calling inventory service by using webflux 
		InventoryResponse[] inventoryResponseArray = webClientBuilder.build()
			    .get()
			    .uri("http://inventory-service/api/inventory", 
			    		UriBuilder -> UriBuilder.queryParam("skuCode", skuCodes).build())
			    .header("Authorization", token)
			    .retrieve()
			    .bodyToMono(InventoryResponse[].class)
			    .block();
		
		List<String> availableSkus = Arrays.stream(inventoryResponseArray)
		        .map(InventoryResponse::getSkuCode)
		        .collect(Collectors.toList());
		
		
		List<OrderLineItems> filtered = new ArrayList<>();

		for (OrderLineItems item : orderLineItems) {
		    for (String sku : availableSkus) {
		        if (item.getSkuCode().equals(sku)) {
		            filtered.add(item);
		            break;
		        }
		    }
		}

		
		if(!filtered.isEmpty()) {
			order.setOrderLineItems(filtered);
			orderRepository.save(order);
			kafkaTemplate.send("notificationTopic", new OrderPlacedEvent(order.getOrderNumber()));
			return "Order Places Successfully";
		}else {
			throw new IllegalStateException("Product is not in stock, please try again later");
		}
	}
	
	private OrderLineItems mapToDto(OrderLineItemsDto orderLineItemsDto) {
		OrderLineItems orderLineItems = new OrderLineItems();
		orderLineItems.setPrice(orderLineItemsDto.getPrice());
		orderLineItems.setQuantity(orderLineItemsDto.getQuantity());
		orderLineItems.setSkuCode(orderLineItemsDto.getSkuCode());
		return orderLineItems;
	}
	
	
	public String fallBackMethod(OrderRequest orderRequest, HttpServletRequest request, RuntimeException runtimeException) {
		return "Something went wrong, Please order after some time!";
	}

}
