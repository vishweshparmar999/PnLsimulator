# PnL Simulator

An event-driven trading and profit-and-loss (PnL) simulation sandbox built with
Java 21, Spring Boot, Kafka, and PostgreSQL. It replays synthetic market data
and models parts of a trading workflow, including simulated executions and
portfolio positions. It does not connect to a real exchange.

> **For experimentation only.** Use synthetic data, not real money or sensitive
> information. This project is not financial advice or production-ready software.

## Components

| Module | Purpose | Default port |
| --- | --- | --- |
| `contracts` | Shared event types and Kafka topic names | — |
| `market-sim-service` | Replays ticks from a CSV file to Kafka | 8081 |
| `bar-aggregator-service` | Aggregates ticks into one-minute bars | 8082 |
| `portfolio-ledger-service` | Records simulated executions and exposes positions | 8083 |
| `risk-guard-service` | Checks signals against a notional limit and kill switch | 8085* |
| `matching-sim-service` | Simulates fills, fees, and slippage for approved orders | 8085 |
| `strategy-engine-service` | Placeholder module; no strategy implementation yet | — |
| `sim-ui-service` | Static UI prototype; no runnable server in this module yet | — |

*The risk service currently has the same configured port as the matching
service. The startup instructions below override risk to port 8084.

The market-data path is **CSV → ticks → one-minute bars**. Separately, a
producer can submit signals to Kafka; the risk service approves or rejects
them, matching generates simulated executions for approved orders, and the
ledger updates positions. There is currently no implemented strategy connecting
bars to signals automatically.

## Prerequisites

- Java 21 and Maven.
- Docker with Docker Compose.
- Free local ports 5432, 9092, and 8081–8085.

## Getting started

Run these commands from the repository root.

1. Start PostgreSQL and Kafka:

   ```sh
   docker compose -f infra/docker-compose.yml up -d
   docker compose -f infra/docker-compose.yml ps
   ```

   Wait for both services to be healthy before starting the applications.

2. Build the modules and install the shared contracts locally:

   ```sh
   mvn clean install
   ```

3. In separate terminals, start the services you need:

   ```sh
   mvn -f market-sim-service/pom.xml spring-boot:run
   ```

   ```sh
   mvn -f bar-aggregator-service/pom.xml spring-boot:run
   ```

   ```sh
   mvn -f portfolio-ledger-service/pom.xml spring-boot:run
   ```

   ```sh
   mvn -f risk-guard-service/pom.xml spring-boot:run -Dspring-boot.run.arguments=--server.port=8084
   ```

   ```sh
   mvn -f matching-sim-service/pom.xml spring-boot:run
   ```

4. Once the market simulator and bar aggregator are running, replay the
   included synthetic ticks and inspect the replay status:

   ```sh
   curl -X POST http://localhost:8081/api/sim/replay
   curl http://localhost:8081/api/sim/status
   ```

   The replay publishes ticks; it does not create trading signals. After the
   aggregator has consumed the ticks, flush its in-memory bars to Kafka:

   ```sh
   curl -X POST http://localhost:8082/api/bars/flush
   ```

5. Inspect the risk configuration and portfolio positions:

   ```sh
   curl http://localhost:8084/api/risk/config
   curl http://localhost:8083/api/portfolio/positions
   ```

   To enable or disable the simulation kill switch:

   ```sh
   curl -X POST 'http://localhost:8084/api/risk/kill-switch?enabled=true'
   curl -X POST 'http://localhost:8084/api/risk/kill-switch?enabled=false'
   ```

Stop the Java processes with `Ctrl+C`, then stop the infrastructure with:

```sh
docker compose -f infra/docker-compose.yml down
```

## Configuration and limitations

- The replay defaults to [`infra/sample-data/sample_ticks.csv`](infra/sample-data/sample_ticks.csv).
  `REPLAY_CSV_PATH` and `REPLAY_DELAY_MS` override the file and delay; the
  `POST /api/sim/replay` endpoint also accepts `csvPath` and `delayMs` query
  parameters.
- [`.env.example`](.env.example) is a template, **not an active configuration
  source by itself**. The Compose file hardcodes its PostgreSQL settings and
  does not reference these variables. In particular, changing the example
  password will not change the Compose database password. The ledger reads
  `POSTGRES_PASSWORD` from its environment, so an exported value must match the
  password configured in Compose.
- Compose uses a publicly known local database password and publishes PostgreSQL
  and unauthenticated Kafka ports on the host. Run this only in a trusted local
  environment; do not expose it to untrusted networks or use these settings in
  production.
- The static [UI prototype](sim-ui-service/src/main/resources/static/index.html)
  expects the ledger at port 8083 and risk at port 8084. It has no server or
  CORS configuration included, so it may not work directly in a browser.
- The project is under development; simulation data and results should not be
  treated as durable or reliable trading records.

## Tests

Run the Maven test suite from the repository root:

```sh
mvn test
```

## License

[MIT](LICENSE)
