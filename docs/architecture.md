  # Architecture – Real-Time Stream Processing with ksqlDB

  This project implements a **layered, event-driven stream processing architecture**
   using **Apache Kafka** and **ksqlDB**, designed for real-time analytics
   and alerting based on energy usage events.

------

  ## High-Level Data Flow

  ```
  ENERGY_RAW_EVENTS  (Kafka Topic)
          ↓
  ENERGY_CLEAN       (Stream – Validation & Filtering)
          ↓
  ENERGY_USAGE_BY_DEVICE        (Table – Global Aggregation)
          ↓
  ENERGY_USAGE_BY_DEVICE_1M     (Windowed Table – Time-based Aggregation)
          ↓
  ENERGY_ALERTS                 (Windowed Table – Alerting)
  ```

------

  ## Architecture Components

  ### 1. ENERGY_RAW_EVENTS (Kafka Topic)

  **Type:** Kafka Topic
   **Created via:** `kafka-topics --create`

  **Role:**
   This topic acts as the **ingestion layer** of the system.

  **Responsibilities:**

  - Receives raw JSON events from the Python producer
  - Stores unvalidated, append-only event data
  - Serves as the immutable source of truth for downstream processing

  Each message represents a single energy reading produced by a device.

------

  ### 2. ENERGY_RAW_EVENTS (ksqlDB Stream)

  **Type:** Stream
   **Source:** `ENERGY_RAW_EVENTS` Kafka topic

  **Role:**
   Provides a **logical stream abstraction** over the raw Kafka topic.

  **Responsibilities:**

  - Defines the schema of incoming events
  - Enables event-time processing using the embedded timestamp field
  - Allows real-time querying and transformation using SQL

  This stream does **not modify data**; it only exposes it for processing.

------

  ### 3. ENERGY_CLEAN (ksqlDB Stream)

  **Type:** Stream (derived)
   **Source:** `ENERGY_RAW_EVENTS`

  **Role:**
   Acts as the **data quality and validation layer**.

  **Responsibilities:**

  - Filters out invalid or incomplete records
  - Enforces business rules (e.g. non-negative power usage)
  - Ensures only trusted data flows into aggregations

  This step protects downstream logic from corrupted or noisy data.

------

  ### 4. ENERGY_USAGE_BY_DEVICE (ksqlDB Table)

  **Type:** Table (non-windowed)
   **Source:** `ENERGY_CLEAN`

  **Role:**
   Maintains a **continuously updated aggregate view** per device.

  **Responsibilities:**

  - Calculates the average power usage per `device_id`
  - Materializes the latest aggregate state
  - Updates values as new events arrive

  This table represents **current state**, not historical events.

------

  ### 5. ENERGY_USAGE_BY_DEVICE_1M (Windowed Table)

  **Type:** Windowed Table (Tumbling Window – 1 Minute)
   **Source:** `ENERGY_CLEAN`

  **Role:**
   Performs **time-based aggregation** using event-time semantics.

  **Responsibilities:**

  - Groups events into fixed 1-minute windows
  - Computes average power usage per device per window
  - Maintains independent state for each `(device_id, window)` pair

  This layer enables **temporal analytics**, not just current state.

------

  ### 6. ENERGY_ALERTS (Windowed Table)

  **Type:** Windowed Table (Alerting Layer)
   **Source:** `ENERGY_CLEAN`

  **Role:**
   Implements the **real-time alerting logic** of the system.

  **Responsibilities:**

  - Monitors average power usage within 1-minute windows
  - Triggers alerts when thresholds are exceeded
  - Materializes alert state per device and window

  Important characteristics:

  - Represents **alert state**, not an alert log
  - Values are **updated**, not appended
  - Fully event-time driven

------

  ## Architectural Characteristics

  - **Event-driven:** All computation reacts to Kafka events
  - **Event-time based:** Windowing uses timestamps from events
  - **Layered design:** Clear separation of concerns
  - **Materialized state:** Tables store continuously updated results
  - **Real-time:** Queries run continuously using `EMIT CHANGES`

------

  ## Why This Architecture Matters

  This architecture closely resembles **real-world streaming systems** used for:

  - IoT monitoring
  - Operational analytics
  - Real-time alerting
  - Streaming ETL pipelines

  It demonstrates:

  - Correct usage of streams vs tables
  - Proper windowed aggregations
  - Stateful stream processing
  - Production-grade design patterns