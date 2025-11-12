# Event-Driven Kafka Application

A production-grade Spring Boot 3.x application with Java 21 implementing event-driven architecture using Apache Kafka with distributed system best practices.

## Features

### Core Features
- ✅ **Event-Driven Architecture** with Apache Kafka
- ✅ **Distributed System Design** with 3-node Kafka cluster
- ✅ **Exactly-Once Semantics** with idempotent producers and transactional consumers
- ✅ **Event Sourcing** with comprehensive event logging
- ✅ **Dead Letter Queue (DLQ)** for failed message handling
- ✅ **Circuit Breaker** pattern with Resilience4j
- ✅ **Retry Mechanism** with exponential backoff
- ✅ **Distributed Caching** with Redis
- ✅ **Distributed Tracing** with Zipkin
- ✅ **Metrics & Monitoring** with Prometheus and Grafana

### Best Practices Implemented
- 🔒 **Security**: Non-root Docker user, secure configurations
- 📊 **Observability**: Health checks, metrics, distributed tracing
- 🔄 **Resilience**: Circuit breakers, retries, bulkheads
- 🎯 **Idempotency**: Duplicate event detection and handling
- 📈 **Scalability**: Horizontal scaling support, partitioning strategy
- 🗄️ **Data Persistence**: PostgreSQL with JPA/Hibernate
- 🚀 **Performance**: Connection pooling, batch processing, compression

## Architecture

### Components
1. **Kafka Cluster** (3 brokers) - Message streaming platform
2. **PostgreSQL** - Primary data store
3. **Redis** - Distributed cache
4. **Zipkin** - Distributed tracing
5. **Prometheus** - Metrics collection
6. **Grafana** - Metrics visualization
7. **Spring Boot App** - Event-driven microservice

### Event Flow
```
Producer → Kafka Topic → Consumer → Business Logic → Database
                ↓
           DLQ (on failure)
```

## Prerequisites

- Java 21
- Maven 3.8+
- Docker & Docker Compose
- 8GB RAM minimum

## Quick Start

### 1. Clone and Build
```bash
cd event-driven-kafka-app
mvn clean package
```

### 2. Start Infrastructure
```bash
docker-compose up -d
```

This starts:
- Kafka cluster (3 brokers) on ports 19092, 19093, 19094
- PostgreSQL on port 5432
- Redis on port 6379
- Zipkin on port 9411
- Prometheus on port 9090
- Grafana on port 3000
- Application on port 8080

### 3. Verify Services
```bash
# Check all services are running
docker-compose ps

# Check application health
curl http://localhost:8080/actuator/health

# Check Kafka health
curl http://localhost:8080/actuator/health/kafka
```

## API Endpoints

### Order Management
```bash
# Create Order
curl -X POST http://localhost:8080/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "CUST-001",
    "currency": "USD",
    "items": [
      {
        "productId": "PROD-001",
        "productName": "Product 1",
        "quantity": 2,
        "price": 99.99
      }
    ]
  }'

# Get Order
curl http://localhost:8080/api/v1/orders/{orderId}

# Get Orders by Customer
curl http://localhost:8080/api/v1/orders/customer/{customerId}

# Update Order Status
curl -X PUT http://localhost:8080/api/v1/orders/{orderId}/status \
  -H "Content-Type: application/json" \
  -d '{
    "newStatus": "CONFIRMED",
    "reason": "Payment received"
  }'
```

### Monitoring Endpoints
```bash
# Health Check
curl http://localhost:8080/actuator/health

# Metrics
curl http://localhost:8080/actuator/metrics

# Prometheus Metrics
curl http://localhost:8080/actuator/prometheus

# Application Info
curl http://localhost:8080/actuator/info
```

## Kafka Topics

- **order-events**: Order creation and updates
- **payment-events**: Payment processing events
- **notification-events**: Notification events
- **dlq-events**: Dead letter queue for failed messages

### Topic Configuration
- **Partitions**: 3
- **Replication Factor**: 3
- **Min In-Sync Replicas**: 2
- **Retention**: 7 days (order/payment), 3 days (notifications), 30 days (DLQ)

## Configuration

### Application Profiles
- `default`: Local development
- `docker`: Docker environment
- `prod`: Production environment

### Key Configurations

#### Kafka Producer
- Idempotence enabled
- Acks: all
- Compression: snappy
- Transactional ID for exactly-once semantics

#### Kafka Consumer
- Manual acknowledgment
- Batch processing
- Isolation level: read_committed
- Cooperative sticky assignor

#### Database
- HikariCP connection pooling
- Optimistic locking with versioning
- Batch inserts/updates

#### Resilience
- Circuit breaker: 50% failure threshold
- Retry: 3 attempts with exponential backoff
- Bulkhead: 25 concurrent calls

## Monitoring & Observability

### Prometheus Metrics
Access at: http://localhost:9090

Custom metrics:
- `events.published` - Total events published
- `events.consumed` - Total events consumed
- `events.failed` - Total failed events
- `events.processing.time` - Event processing duration
- `events.dlq` - Events sent to DLQ
- `events.retry` - Retry attempts

### Grafana Dashboards
Access at: http://localhost:3000 (admin/admin)

### Zipkin Tracing
Access at: http://localhost:9411

## Distributed System Features

### 1. Exactly-Once Semantics
- Idempotent producers
- Transactional consumers
- Event deduplication

### 2. Fault Tolerance
- Kafka replication (RF=3)
- Circuit breakers
- Automatic retries
- Dead letter queue

### 3. Scalability
- Horizontal scaling support
- Partitioning strategy
- Consumer groups
- Connection pooling

### 4. Consistency
- Optimistic locking
- Event sourcing
- Audit trail

## Development

### Run Locally
```bash
# Start infrastructure only
docker-compose up -d zookeeper kafka-1 kafka-2 kafka-3 postgres redis zipkin

# Run application
mvn spring-boot:run
```

### Run Tests
```bash
mvn test
```

### Build Docker Image
```bash
docker build -t event-driven-app:latest .
```

## Production Deployment

### Environment Variables
```bash
KAFKA_BOOTSTRAP_SERVERS=kafka1:9092,kafka2:9092,kafka3:9092
DATABASE_URL=jdbc:postgresql://db-host:5432/eventdb
DATABASE_USERNAME=dbuser
DATABASE_PASSWORD=dbpass
REDIS_HOST=redis-host
REDIS_PORT=6379
ZIPKIN_URL=http://zipkin:9411
SPRING_PROFILES_ACTIVE=prod
```

### Kubernetes Deployment
See `k8s/` directory for Kubernetes manifests (to be added).

## Troubleshooting

### Check Kafka Connectivity
```bash
docker exec -it kafka-1 kafka-topics --list --bootstrap-server localhost:9092
```

### View Application Logs
```bash
docker-compose logs -f app
```

### Check Database
```bash
docker exec -it postgres psql -U postgres -d eventdb
```

### Monitor Consumer Lag
```bash
docker exec -it kafka-1 kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group event-driven-app-group
```

## Performance Tuning

### JVM Options
```bash
-XX:+UseG1GC
-XX:MaxRAMPercentage=75.0
-XX:+UseStringDeduplication
```

### Kafka Tuning
- Adjust `batch.size` and `linger.ms` for throughput
- Tune `max.poll.records` for consumer performance
- Configure `compression.type` based on workload

### Database Tuning
- Adjust HikariCP pool size
- Enable batch processing
- Use appropriate indexes

## License

MIT License

## Contributing

Contributions are welcome! Please read CONTRIBUTING.md for details.

## Support

For issues and questions, please open a GitHub issue.
