## Kafka Microservices Tutorial (Lama Dev)

### Overview
This project demonstrates an event-driven microservices architecture using Apache Kafka to orchestrate a simple e‑commerce checkout flow.

- Client UI triggers a payment request
- Payment service produces `payment-successful`
- Order service consumes `payment-successful`, then produces `order-successful`
- Email service consumes `order-successful`, then produces `email-successful`
- Analytics service consumes all events and logs business insights

A small monolithic backend is also included to contrast a sequential, non‑Kafka implementation.

### Repository Structure
- `MICROSERVICES/services/kafka/`
  - `docker-compose.yml`: 3 Kafka brokers (KRaft) + Kafka UI
  - `index.js`: Topic bootstrapper
- `MICROSERVICES/services/payment-service/`: HTTP API that produces `payment-successful`
- `MICROSERVICES/services/order-service/`: Consumes `payment-successful`, produces `order-successful`
- `MICROSERVICES/services/email-service/`: Consumes `order-successful`, produces `email-successful`
- `MICROSERVICES/services/analytic-service/`: Consumes payment/order/email events and logs
- `MICROSERVICES/services/client/`: Next.js storefront UI (Checkout)
- `backend/`: Monolithic example simulating the same flow without Kafka

### Prerequisites
- Node.js 18+
- Docker and Docker Compose
- Ports available:
  - Kafka external: `9094`, `9095`, `9096`
  - Kafka UI: `8081`
  - Payment service: `8000`
  - Client UI: `3000`

### Topics
- `payment-successful`
- `order-successful`
- `email-successful`

### Quick Start

1) Start Kafka and UI
```bash
cd MICROSERVICES/services/kafka
docker compose up -d
```
- Kafka UI: http://localhost:8081

2) Create topics
```bash
# still in MICROSERVICES/services/kafka
npm i
node index.js
```

3) Start microservices
```bash
# Payment service (HTTP -> Kafka)
cd MICROSERVICES/services/payment-service
npm i
npm start   # :8000

# Order service (consume payment-successful -> produce order-successful)
cd ../order-service
npm i
node index.js

# Email service (consume order-successful -> produce email-successful)
cd ../email-service
npm i
node index.js

# Analytics service (consume all -> log)
cd ../analytic-service
npm i
node index.js
```

4) Start client UI
```bash
cd MICROSERVICES/services/client
npm i
npm run dev   # http://localhost:3000
```

5) Test the flow
- Open the client at `http://localhost:3000`
- Click “CHECKOUT”
- Verify logs across services and inspect topics/messages in Kafka UI

### Monolith (Optional Comparison)
A sequential, non‑Kafka implementation exists under `backend/`.

Run:
```bash
cd backend
npm i
node index.js   # :8000
```

Endpoint:
- `POST /order`
  - Body: `{ "cart": [{ "id": 1, "name": "...", "price": 10.0 }] }`
  - Uses dummy auth and simulates `pay`, `createOrder`, `sendEmail`, `logAnalytics`.

### Services Summary
- `payment-service`
  - Endpoint: `POST /payment-service`
  - Produces: `payment-successful` with `{ cart, userId }`
- `order-service`
  - Consumes: `payment-successful`
  - Produces: `order-successful` with `{ orderId, userId }`
- `email-service`
  - Consumes: `order-successful`
  - Produces: `email-successful` with `{ emailId, userId }`
- `analytic-service`
  - Consumes: `payment-successful`, `order-successful`, `email-successful`
  - Logs derived insights

### Configuration
- Brokers: `localhost:9094, localhost:9095, localhost:9096`
- Distinct `groupId` per service
- Adjust topic names/brokers in each service `index.js` if needed

### Troubleshooting
- Topics missing: run the bootstrapper (`node MICROSERVICES/services/kafka/index.js`)
- Connection refused: ensure Docker is running, brokers are healthy, and ports `9094/9095/9096` are free
- Consumer not receiving: verify unique `groupId`; use `fromBeginning` only for historical reads
- CORS (client -> payment-service): ensure `origin` matches `http://localhost:3000`

### Tech Stack
- Kafka (Bitnami KRaft), Kafka UI
- Node.js, Express, KafkaJS
- Next.js (client)
- UUID (monolith demo)

### License
MIT (or your preferred license)


