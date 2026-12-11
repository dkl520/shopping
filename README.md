# 运行
1. docker compose up -d            # 启动 Kafka
2. mvn clean package -DskipTests
3. 分别在三个终端运行：
   java -jar product-service/target/product-service-1.0.jar
   java -jar order-service/target/order-service-1.0.jar
   java -jar shipping-service/target/shipping-service-1.0.jar
# 测试
curl -X POST localhost:8082/orders -H 'Content-Type: application/json' -d '{"productId":1,"quantity":2}'
curl localhost:8082/orders/1     # 状态 PENDING -> CONFIRMED
curl localhost:8081/products/1   # 库存 100 -> 98
curl localhost:8083/shipments    # 已创建发货单



库存不足：quantity 设为 1000，订单变 CANCELLED
