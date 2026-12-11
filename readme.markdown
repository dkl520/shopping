

## English

### Overview

The project has three Spring Boot services and Kafka. It uses both asynchronous messaging and synchronous HTTP:

| Service | Port | Responsibility | Inter-service communication |
| --- | --- | --- | --- |
| `order-service` | 8082 | Create/query orders and process inventory results | Publishes order events and consumes inventory events via Kafka; calls shipping using `RestTemplate` |
| `product-service` | 8081 | Manage products and inventory | Consumes order events and publishes inventory results via Kafka |
| `shipping-service` | 8083 | Create/query shipment records | Exposes HTTP endpoints; its code has no Kafka producer or consumer |
| Kafka | 9092 | Transport events | Topics: `order-events` and `inventory-events` |

```text
Client --HTTP POST /orders--> Order service
Order service --Kafka order-events--> Product service
Product service --Kafka inventory-events--> Order service
Order service --HTTP POST /shipments (RestTemplate)--> Shipping service
Client --HTTP GET--> Each service for results
```

The order service does not call the product service directly over HTTP, and product and shipping do not call each other. Kafka decouples order creation from inventory processing; the shipping HTTP request is synchronous and is made while the order service handles a successful inventory event. The inherited Kafka dependency alone does not mean every service uses Kafka.

### Order data flow

1. The client sends `{"productId":1,"quantity":2}` to `POST http://localhost:8082/orders`. The order service generates an incrementing `id`, stores the order as `PENDING`, sends an event, and returns the order. Inventory processing is asynchronous, so the order must not be assumed confirmed when the response arrives.
2. The order service sends JSON to `order-events`, for example `{"orderId":1,"productId":1,"quantity":2}`. `orderId` correlates subsequent processing. The message has no `type` field, although the code comment calls it `ORDER_CREATED`.
3. The product service consumes the event, deduplicates by `orderId` in the current process, and looks up `productId`. It subtracts `quantity` if the product exists and has enough stock; otherwise stock is unchanged.
4. The product service sends JSON to `inventory-events`: `{"orderId":1,"type":"INVENTORY_RESERVED"}` on success, or `{"orderId":1,"type":"INVENTORY_INSUFFICIENT"}` on failure. The message does not include the product, quantity, or remaining stock.
5. On `INVENTORY_RESERVED`, the order service changes an existing order to `CONFIRMED`, then uses `RestTemplate` to POST `{"orderId":1}` to `http://localhost:8083/shipments`. Any other `type` changes an existing order to `CANCELLED` without calling shipping.
6. The shipping service creates and returns `{"orderId":1,"status":"SHIPPED"}` and stores it in an in-memory list. The order service does not use the response; clients can query each service for the results. `SHIPPED` is a status assigned by this demo, not evidence of an actual carrier integration.

For example, product 1 starts with stock 100. Ordering 2 should normally leave stock 98, confirm the order and create a shipment; ordering 1000 should cancel the order without a shipment. These are expected code paths, not results from a runtime test.

### Data and endpoints

| Data | Fields | Purpose |
| --- | --- | --- |
| Order | `id`, `productId`, `quantity`, `status` | Local order state; creation only uses `productId` and `quantity` from the request |
| Product | `id`, `name`, `quantity`, `price` | Local product and stock; initial product is `1`, `iPhone`, `100`, `999.0` |
| Order event | `orderId`, `productId`, `quantity` | Order service → Kafka → product service |
| Inventory event | `orderId`, `type` | Product service → Kafka → order service |
| Shipping request | `orderId` | Order service → HTTP → shipping service |
| Shipment record/response | `orderId`, `status` | Created and stored by shipping; response is returned to order but not used |

Client endpoints: order exposes `POST /orders`, `GET /orders`, `GET /orders/{id}`; product exposes `GET /products`, `GET /products/{id}`, `POST /products` (insert or replace by `id`), `DELETE /products/{id}`; shipping exposes `POST /shipments`, `GET /shipments`. A missing individual order or product returns `404`. The shipment creation endpoint uses only the request's `orderId` and sets `status` to `SHIPPED`.

### Configuration and limitations

- Kafka is configured at `localhost:9092`; consumer groups are `product` and `order`. Values use JSON serialization/deserialization, without producer type headers; each consumer configures its own event type. Topic names are in code. `earliest` applies when there is no usable committed offset; it does not mean every startup replays all messages.
- `docker-compose.yml` defines only Kafka (`apache/kafka:3.8.0`) and its port mapping; it does not define the applications or explicitly create topics. Start the services separately using the commands in the root `README.md`.
- Orders, stock, shipments and product-side deduplication are in memory, not a database, and are lost on restart. Order IDs also reset; replayed messages may deduct stock again.
- Send results are not awaited or explicitly handled. There is no cross-service transaction, compensation, or reliable-delivery guarantee in the code. Product-side deduplication is not persistent, and the order consumer does not deduplicate; duplicate successful inventory events can create duplicate shipments.
- The order is marked `CONFIRMED` before the shipping call; there is no code-level rollback if that call fails. A successful inventory event still calls shipping even when the order is absent.
- Order quantities are not explicitly validated; a negative quantity increases stock. This is a limitation of the current implementation, not recommended business behavior.

### Source references

- Order endpoints, event production/consumption and `RestTemplate`: `order-service/src/main/java/com/demo/order/App.java`; configuration: `order-service/src/main/resources/application.properties`.
- Product endpoints, inventory processing and events: `product-service/src/main/java/com/demo/product/App.java`; configuration: `product-service/src/main/resources/application.properties`.
- Shipping endpoints: `shipping-service/src/main/java/com/demo/shipping/App.java`; port: `shipping-service/src/main/resources/application.properties`.
- Dependencies and modules: root `pom.xml`; Kafka container: `docker-compose.yml`.

# 微服务通信与数据流 / Microservice communication and data flow

## 中文

### 总览

这个项目包含三个 Spring Boot 服务和一个 Kafka。服务间既有异步消息，也有同步 HTTP 调用：

| 服务 | 端口 | 职责 | 服务间通信 |
| --- | --- | --- | --- |
| 订单服务 `order-service` | 8082 | 创建和查询订单、处理库存结果 | 向 Kafka 发布订单事件、消费库存事件；通过 `RestTemplate` 调用配送服务 |
| 商品服务 `product-service` | 8081 | 管理商品和库存 | 消费订单事件、向 Kafka 发布库存结果 |
| 配送服务 `shipping-service` | 8083 | 创建和查询发货记录 | 提供 HTTP 接口；代码中没有 Kafka 消费者或生产者 |
| Kafka | 9092 | 传递订单和库存事件 | 两个主题：`order-events`、`inventory-events` |

```text
客户端 --HTTP POST /orders--> 订单服务
订单服务 --Kafka order-events--> 商品服务
商品服务 --Kafka inventory-events--> 订单服务
订单服务 --HTTP POST /shipments (RestTemplate)--> 配送服务
客户端 --HTTP GET--> 各服务查询结果
```

订单服务没有通过 HTTP 直接调用商品服务；商品和配送服务之间也没有直接调用。Kafka 让订单创建与库存处理异步解耦，而配送调用是订单服务处理库存成功事件时发起的同步 HTTP 请求。项目依赖 Spring Web 和 Spring Kafka；依赖存在不代表每个服务都实际使用 Kafka。

### 一次订单的数据流

1. 客户端向 `POST http://localhost:8082/orders` 发送 `{"productId":1,"quantity":2}`。订单服务生成自增 `id`，以 `PENDING` 状态保存订单，发送订单事件，并返回订单；库存结果是异步处理的，不能假设返回时订单已确认。
2. 订单服务向 `order-events` 发送 JSON，例如 `{"orderId":1,"productId":1,"quantity":2}`。`orderId` 是关联后续处理的订单编号；消息没有 `type` 字段，虽然代码注释称其为 `ORDER_CREATED`。
3. 商品服务消费该事件，以 `orderId` 在当前进程内去重，查找 `productId`。商品存在且库存足够时扣减 `quantity`；商品不存在或库存不足时不扣减。
4. 商品服务向 `inventory-events` 发送 JSON：成功时 `{"orderId":1,"type":"INVENTORY_RESERVED"}`，失败时 `{"orderId":1,"type":"INVENTORY_INSUFFICIENT"}`。该消息不包含商品、数量或剩余库存。
5. 订单服务消费库存事件：`INVENTORY_RESERVED` 将存在的订单改为 `CONFIRMED`，然后用 `RestTemplate` 向 `http://localhost:8083/shipments` 发送 `{"orderId":1}`；其他 `type` 将存在的订单改为 `CANCELLED`，不发起配送请求。
6. 配送服务创建并返回 `{"orderId":1,"status":"SHIPPED"}`，保存到内存列表。订单服务不使用配送响应；客户端可分别查询订单、商品和发货记录。此处 `SHIPPED` 是本项目写入的状态，不代表实际接入了承运商。

例如，初始商品 1 的库存为 100，下单数量为 2 时，正常处理后预期库存为 98、订单为 `CONFIRMED`，并出现一条发货记录；数量为 1000 时预期订单为 `CANCELLED`，不创建发货记录。这些是代码的预期流程，不是运行验证结果。

### 数据与接口

| 数据 | 字段 | 用途 |
| --- | --- | --- |
| 订单 | `id`、`productId`、`quantity`、`status` | 本地订单状态；创建请求实际只使用 `productId` 和 `quantity` |
| 商品 | `id`、`name`、`quantity`、`price` | 本地商品和库存；初始商品为 `1`、`iPhone`、`100`、`999.0` |
| 订单事件 | `orderId`、`productId`、`quantity` | 订单服务 → Kafka → 商品服务 |
| 库存事件 | `orderId`、`type` | 商品服务 → Kafka → 订单服务 |
| 配送请求 | `orderId` | 订单服务 → HTTP → 配送服务 |
| 发货记录/响应 | `orderId`、`status` | 配送服务创建和保存；响应返回订单服务，但未被使用 |

客户端接口：订单服务提供 `POST /orders`、`GET /orders`、`GET /orders/{id}`；商品服务提供 `GET /products`、`GET /products/{id}`、`POST /products`（按 `id` 新增或覆盖）、`DELETE /products/{id}`；配送服务提供 `POST /shipments`、`GET /shipments`。找不到单个订单或商品时返回 `404`。配送创建接口只使用请求中的 `orderId`，状态固定为 `SHIPPED`。

### 配置、边界与注意事项

- Kafka 地址配置为 `localhost:9092`，消费者组分别是 `product` 和 `order`；值使用 JSON 序列化/反序列化，发送时不添加类型头，接收方配置自己的事件类型。主题名写在代码中。`earliest` 仅在没有可用已提交偏移量时决定从最早位置开始，并不意味着每次启动都重放全部消息。
- `docker-compose.yml` 只定义了 Kafka（`apache/kafka:3.8.0`）及端口映射，没有定义三个应用或显式创建主题。服务需另行启动；根目录 `README.md` 有运行命令。
- 订单、库存、发货记录和商品侧去重集合都在内存中，没有数据库；进程重启后丢失。订单编号也会重置，消息重放可能再次扣库存。
- 发送结果没有等待或显式处理；代码没有跨服务事务、补偿或可靠投递保证。商品侧去重不是持久化的，订单侧没有消费去重，重复库存成功事件可能创建重复发货记录。
- 订单在调用配送之前已更新为 `CONFIRMED`；配送调用失败时没有代码内回滚。即使找不到对应订单，库存成功事件仍会触发配送调用。
- 没有显式校验下单数量；负数会使库存增加。这是当前实现的限制，而不是推荐的业务行为。

### 源码位置

- 订单接口、事件发送/消费与 `RestTemplate`：`order-service/src/main/java/com/demo/order/App.java`；配置：`order-service/src/main/resources/application.properties`。
- 商品接口、库存处理与事件：`product-service/src/main/java/com/demo/product/App.java`；配置：`product-service/src/main/resources/application.properties`。
- 配送接口：`shipping-service/src/main/java/com/demo/shipping/App.java`；端口：`shipping-service/src/main/resources/application.properties`。
- 依赖和模块：根目录 `pom.xml`；Kafka 容器：`docker-compose.yml`。