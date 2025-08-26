# Trade Settlement System - 2-Week Training Program

## Problem Statement

Create a **Trade Settlement System** that processes financial trade files, validates trade data, and manages settlement workflows. The system should demonstrate enterprise-grade asynchronous communication patterns while remaining simple enough for a 2-week development cycle.

### Business Context
A financial institution needs to process daily trade files containing stock transactions. Each trade must be validated, enriched with market data, and settled. The system should handle high volumes gracefully with proper error handling and reliability patterns.

## System Architecture

```
                                     ┌──────────────────┐  
                                     │                  │  
                                     │   H2 Database    │  
                                     │   (In-Memory)    │  
                                     │                  │  
                                     └──────────────────┘
                                               │
                                               │
┌─────────────────┐    HTTP/REST     ┌──────────────────┐
│                 │ ───────────────▶ │                  │
│   Angular UI    │                  │  Trade Service   │──┐
│   (Frontend)    │◀──────────────── │  (Spring Boot)   │  │
│                 │                  │                  │  │
└─────────────────┘                  └──────────────────┘  │
                                                │          │ 
                                                │          │
                                          Kafka Topics     │
                                                │          │
                                                ▼          │
                                     ┌──────────────────┐  │
                                     │                  │  │
                                     │Settlement Service│  │
                                     │  (Spring Boot)   │  │
                                     │                  │  │
                                     └──────────────────┘  │
                                                │          │
                                                │          │
                                                ▼          │
                                     ┌──────────────────┐  │
                                     │                  │  │
                                     │   H2 Database    │  │
                                     │   (In-Memory)    │  │
                                     │                  │  │
                                     └──────────────────┘  │
                                                           │
          ┌────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────┐    ┌──────────────────┐    ┌──────────────────┐
│                 │    │                  │    │                  │
│     Redis       │    │      Kafka       │    │   Kafka Topics   │
│  (Idempotency   │    │    (Message      │    │                  │
│   & Caching)    │    │     Broker)      │    │ • trade-events   │
│                 │    │                  │    │ • settlement-events  │
└─────────────────┘    └──────────────────┘    │ • trade-dlq      │
                                               └──────────────────┘
```
![Plant UML diagram](Trade_and_Settlement_Services_Architecture-Trade_and_Settlement_Services_Architecture.png)

```plantuml
@startuml Trade and Settlement Services Architecture

!define RECTANGLE rectangle
!define DATABASE database
!define QUEUE queue
!define COMPONENT component

' Styling
skinparam componentStyle rectangle
skinparam backgroundColor #FFFFFF
skinparam component {
    BackgroundColor #E7F5FF
    BorderColor #1E1E1E
    FontColor #1E1E1E
}
skinparam database {
    BackgroundColor #FFFFFF
    BorderColor #1E1E1E
}
skinparam queue {
    BackgroundColor #40C057
    BorderColor #087F5B
}
skinparam rectangle {
    BackgroundColor #04AAF7
    BorderColor #000000
}
skinparam arrow {
    Color #1E1E1E
}

' Title
title Trade and Settlement Services Architecture

' Components
rectangle "Angular UI" as UI {
}

component "Trade Service" as TradeService {
}

component "Settlement Service" as SettlementService {
}

' Databases
database "TradeDB" as TradeDB {
}

database "Settlement DB" as SettlementDB {
}

' Cache
database "Redis\n(Trade Cache)" as RedisTradeCache {
}

database "Redis\n(Settlement Cache)" as RedisSettlementCache {
}

' Message Broker
queue "Kafka" as Kafka {
    rectangle "trade event topic" as TradeTopic
    rectangle "settlement event topic" as SettlementTopic
}

' Relationships

' UI to Trade Service
UI --> TradeService : REST API Calls
UI <-- TradeService : SSE

' Trade Service connections
TradeService --> TradeDB : Persist Domain\nEntities
TradeService --> RedisTradeCache : Maintain\nIdempotency Keys
TradeService --> TradeTopic : Publish Domain Events

' Trade Service subscribes to events
TradeTopic --> TradeService : Subscribe to\nDomain Events
SettlementTopic --> TradeService : Subscribe to\nDomain Events

' Settlement Service connections
SettlementService --> SettlementDB : Persist Domain\nEntities
SettlementService --> RedisSettlementCache : Maintain\nIdempotency Keys
SettlementService --> SettlementTopic : Publish Domain Events

' Settlement Service subscribes to events
TradeTopic --> SettlementService : Subscribe to\nDomain Events

' Notes
note right of Kafka
  Event-driven architecture
  using Apache Kafka for
  inter-service communication
end note

note bottom of UI
  Angular frontend communicates
  with Trade Service via REST
  and receives updates via SSE
end note

@enduml

```
## Sequence Diagrams
### File Upload and Processing Flow

```mermaid
sequenceDiagram
    participant UI as Angular UI
    participant TS as Trade Service
    participant R as Redis
    participant TDB as Trade Database
    participant TAJ as Trade @Scheduled Job
    participant K as Kafka
    participant SS as Settlement Service
    participant SDB as Settlement Database
    participant SAJ as Settlement @Scheduled Job
    participant SR as Redis

    UI->>+TS: POST /api/trades/upload (CSV file)
    TS->>TS: Generate batch ID
    TS->>+R: Check idempotency key
    R-->>-TS: Key not exists
    TS->>+TS: Forward file data with batch ID
    
    TS->>TS: Parse CSV file
    TS->>TS: Validate trade format
    TS->>R: Store idempotency key
    TS->>TDB: Persist trade data records with batchID and state=UPLOADED in trade table
    TS->>TDB: Persist trade_created event records in outbox table
    TS-->>-UI: Return upload confirmation with batch ID & status
    TAJ->>TDB: Query outbox table for unprocessed records
    loop For each unprocessed event record in outbox table
        TAJ->>K: Publish to trade-events topic
        TAJ->>TDB: Update outbox table record with processing time
    end

    Note over TS: Async Processing Begins
    K->>+TS: Consume trade-events(trade_created)
    TS->>+R: Check idempotency key
    TS->>TS: Run validation logic
    TS->>TDB: Update trade data records state=VALIDATED in trade table
    TS->>TDB: Persist trade_validated event records in outbox table
    TS-->>-K: Ack message
    TAJ->>TDB: Query outbox table for unprocessed records
    loop For each unprocessed event record in outbox table
        TAJ->>K: Publish to trade-events topic
        TAJ->>TDB: Update outbox table record with processing time
    end
    
    
    Note over SS: Async Processing Begins
    K->>+SS: Consume trade_validated events from trade-events topic
    SS->>SR: Check idempotency key
    SS->>SS: Apply settlement logic
    SS->>+SDB: Persist settlement record in settlement table
    SS->>SDB: Persist settlement_completed event records in outbox table
    SS-->>-K: Ack message
    SAJ->>SDB: Query outbox table for unprocessed event records
    loop For each unprocessed event record in outbox table
        SAJ->>K: Publish to settlement-events topic
        SAJ->>SDB: Update outbox table record with processing time
    end
    
    K->>TS: Consume settlement_completed/settlement_failed events from settlement-events topic
    TS->>TDB: Update trade records with status=SETTLED or FAILED
    TS->>UI: SSE: Trade status update
```

### Real-Time Status Updates Flow

```mermaid
sequenceDiagram
    participant UI as Angular UI
    participant SSE as SSE Emitter
    participant TS as Trade Service
    participant K as Kafka
    participant SS as Settlement Service

    UI->>+TS: GET /api/trades/status/stream
    TS->>+SSE: Create SSE connection
    SSE-->>-TS: Emitter created
    TS-->>-UI: SSE stream established
    
    Note over TS: Settlement events
    SS->>+K: Publish settlement_completed or settlement_failed events on settlement-events topic
    
    K->>+TS: Consume events from settlement-events topic
    TS->>TS: Persist status update to database
    TS->>+SSE: Broadcast updates to all emitters
    SSE->>UI: SSE: trade-status event
    SSE-->>-TS: Event sent
    
    
    Note over UI: Dashboard updates
    UI->>UI: Update metrics
    UI->>UI: Refresh activity feed
    UI->>UI: Update processing chart
```

## Trade Precessing Saga

| Step  | Triggering event      | Participant        | Command         | Published events                               |
|-------|-----------------------|--------------------|-----------------|------------------------------------------------|
| 1     |                       | Trading Service    | createTrade()   | - Trade Created                                |
| 2     | Trade Created         | Trading Service    | validateTrade() | - Trade Validated                              |
| 3     | Trade Validated       | Settlement Service | settleTrade()   | - Settlement Completed<br/>- Settlement Failed |
| 4.a.1 | Settlement Completed  | Trading Service    | competeTrade()  |                                                |
| 4.b.1 | Settlement Failed     | Trading Service    | failTrade()     |                                                |


## OpenAPI Specification

```yaml
openapi: 3.0.3
info:
  title: Trade Settlement System API
  description: |
    RESTful API for the Trade Settlement System training application.
    Handles trade file uploads, processing status tracking, and trade data retrieval.
  version: 1.0.0
  contact:
    name: Development Team
    email: dev-team@company.com
  license:
    name: MIT
    url: https://opensource.org/licenses/MIT

servers:
  - url: http://localhost:8080
    description: Local development server
  - url: https://api-gateway.trade-settlement.local
    description: Local environment

tags:
  - name: Trades
    description: Trade file upload and management operations
  - name: Status
    description: Real-time status monitoring and updates
  - name: Health
    description: System health and monitoring

paths:
  /api/trades/upload:
    post:
      tags:
        - Trades
      summary: Upload trade file
      description: |
        Upload a CSV file containing trade records for processing.
        Supports multipart file upload with validation.
      operationId: uploadTradeFile
      requestBody:
        required: true
        content:
          multipart/form-data:
            schema:
              type: object
              properties:
                file:
                  type: string
                  format: binary
                  description: CSV file containing trade records
                batchName:
                  type: string
                  description: Optional batch name for tracking
                  example: "morning_trades_2025-01-15"
              required:
                - file
      responses:
        '200':
          description: File uploaded successfully
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/UploadResponse'
        '400':
          description: Invalid file format or validation errors
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/ErrorResponse'
        '413':
          description: File too large
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/ErrorResponse'
        '500':
          description: Internal server error
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/ErrorResponse'

  /api/trades:
    get:
      tags:
        - Trades
      summary: Get all trades
      description: Retrieve paginated list of trades with optional filtering
      operationId: getAllTrades
      parameters:
        - name: page
          in: query
          description: Page number (0-based)
          required: false
          schema:
            type: integer
            minimum: 0
            default: 0
        - name: size
          in: query
          description: Number of items per page
          required: false
          schema:
            type: integer
            minimum: 1
            maximum: 100
            default: 20
        - name: status
          in: query
          description: Filter by trade status
          required: false
          schema:
            $ref: '#/components/schemas/TradeStatus'
        - name: symbol
          in: query
          description: Filter by trading symbol
          required: false
          schema:
            type: string
            example: "AAPL"
        - name: batchId
          in: query
          description: Filter by batch ID
          required: false
          schema:
            type: string
        - name: startDate
          in: query
          description: Filter trades from this date (ISO 8601)
          required: false
          schema:
            type: string
            format: date-time
        - name: endDate
          in: query
          description: Filter trades until this date (ISO 8601)
          required: false
          schema:
            type: string
            format: date-time
      responses:
        '200':
          description: Trades retrieved successfully
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/TradePageResponse'
        '400':
          description: Invalid query parameters
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/ErrorResponse'

  /api/trades/{tradeId}:
    get:
      tags:
        - Trades
      summary: Get trade by ID
      description: Retrieve detailed information for a specific trade
      operationId: getTradeById
      parameters:
        - name: tradeId
          in: path
          description: Unique trade identifier
          required: true
          schema:
            type: string
            example: "T001"
      responses:
        '200':
          description: Trade found
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/Trade'
        '404':
          description: Trade not found
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/ErrorResponse'

  /api/trades/{tradeId}/status:
    get:
      tags:
        - Status
      summary: Get trade processing status
      description: |
        Get the current processing status of a specific trade.
        Implements request-reply pattern with correlation ID.
      operationId: getTradeStatus
      parameters:
        - name: tradeId
          in: path
          description: Unique trade identifier
          required: true
          schema:
            type: string
            example: "T001"
        - name: timeout
          in: query
          description: Request timeout in seconds
          required: false
          schema:
            type: integer
            minimum: 1
            maximum: 60
            default: 30
      responses:
        '200':
          description: Status retrieved successfully
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/TradeStatusResponse'
        '404':
          description: Trade not found
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/ErrorResponse'
        '408':
          description: Request timeout
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/ErrorResponse'

  /api/trades/status/stream:
    get:
      tags:
        - Status
      summary: Real-time status updates stream
      description: |
        Server-Sent Events endpoint for real-time trade status updates.
        Provides continuous stream of processing events for dashboard updates.
      operationId: streamTradeStatus
      responses:
        '200':
          description: SSE stream established
          content:
            text/event-stream:
              schema:
                type: string
                description: |
                  Server-Sent Events stream with the following event types:
                  - trade-status: Individual trade status updates
                  - batch-progress: Batch processing progress
                  - system-metrics: Overall system metrics
              examples:
                trade-status:
                  summary: Trade status update event
                  value: |
                    event: trade-status
                    data: {"tradeId":"T001","status":"SETTLED","timestamp":"2025-01-15T10:30:00Z"}
                batch-progress:
                  summary: Batch progress update
                  value: |
                    event: batch-progress
                    data: {"batchId":"batch_001","processed":150,"total":200,"percentage":75}

  /api/trades/search:
    get:
      tags:
        - Trades
      summary: Search trades
      description: Full-text search across trade data
      operationId: searchTrades
      parameters:
        - name: q
          in: query
          description: Search query string
          required: true
          schema:
            type: string
            example: "AAPL trader1"
        - name: page
          in: query
          schema:
            type: integer
            default: 0
        - name: size
          in: query
          schema:
            type: integer
            default: 20
      responses:
        '200':
          description: Search results
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/TradePageResponse'

  /api/batches:
    get:
      tags:
        - Trades
      summary: Get all batches
      description: Retrieve list of uploaded trade batches
      operationId: getAllBatches
      responses:
        '200':
          description: Batches retrieved successfully
          content:
            application/json:
              schema:
                type: array
                items:
                  $ref: '#/components/schemas/TradeBatch'

  /api/batches/{batchId}/summary:
    get:
      tags:
        - Status
      summary: Get batch processing summary
      description: Get aggregated processing metrics for a specific batch
      operationId: getBatchSummary
      parameters:
        - name: batchId
          in: path
          required: true
          schema:
            type: string
      responses:
        '200':
          description: Batch summary retrieved
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/BatchSummary'

  /api/health:
    get:
      tags:
        - Health
      summary: Health check
      description: Get system health status including dependencies
      operationId: getHealth
      responses:
        '200':
          description: System is healthy
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/HealthResponse'
        '503':
          description: System is unhealthy
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/HealthResponse'

  /api/metrics:
    get:
      tags:
        - Health
      summary: System metrics
      description: Get system performance and processing metrics
      operationId: getMetrics
      responses:
        '200':
          description: Metrics retrieved successfully
          content:
            application/json:
              schema:
                $ref: '#/components/schemas/SystemMetrics'

components:
  schemas:
    Trade:
      type: object
      required:
        - tradeId
        - symbol
        - quantity
        - price
        - side
        - traderId
        - tradeDate
        - status
      properties:
        tradeId:
          type: string
          description: Unique trade identifier
          example: "T001"
        symbol:
          type: string
          description: Trading symbol
          example: "AAPL"
        quantity:
          type: integer
          minimum: 1
          description: Number of shares
          example: 100
        price:
          type: number
          format: double
          minimum: 0
          description: Price per share
          example: 150.25
        side:
          type: string
          enum: [BUY, SELL]
          description: Trade side
          example: "BUY"
        traderId:
          type: string
          description: Trader identifier
          example: "trader1"
        tradeDate:
          type: string
          format: date-time
          description: Trade execution timestamp
          example: "2025-01-15T10:30:00Z"
        settlementDate:
          type: string
          format: date-time
          description: Settlement date (T+2)
          example: "2025-01-17T10:30:00Z"
        settlementAmount:
          type: number
          format: double
          description: Total settlement amount
          example: 15025.00
        status:
          $ref: '#/components/schemas/TradeStatus'
        batchId:
          type: string
          description: Batch identifier from upload
          example: "batch_20250115_001"
        errorMessage:
          type: string
          description: Error message if status is FAILED
          example: "Invalid symbol: UNKNOWN"
        createdAt:
          type: string
          format: date-time
          example: "2025-01-15T10:30:00Z"
        updatedAt:
          type: string
          format: date-time
          example: "2025-01-15T10:35:00Z"

    TradeStatus:
      type: string
      enum:
        - UPLOADED
        - VALIDATED
        - VALIDATION_FAILED
        - SETTLED
        - FAILED
      description: |
        Trade processing status:
        - UPLOADED: File uploaded, pending validation
        - VALIDATED: Validation completed successfully
        - VALIDATION_FAILED: Validation failed - will not be processed
        - SETTLED: Settlement completed
        - FAILED: Processing failed

    UploadResponse:
      type: object
      required:
        - success
        - batchId
        - totalTrades
      properties:
        success:
          type: boolean
          example: true
        batchId:
          type: string
          description: Unique batch identifier for tracking
          example: "batch_20250115_001"
        totalTrades:
          type: integer
          description: Number of trades in the uploaded file
          example: 150
        validTrades:
          type: integer
          description: Number of valid trades processed
          example: 148
        invalidTrades:
          type: integer
          description: Number of invalid trades rejected
          example: 2
        correlationId:
          type: string
          description: Request correlation ID for tracking
          example: "corr_12345"
        message:
          type: string
          example: "File uploaded successfully and processing started"
        estimatedProcessingTime:
          type: integer
          description: Estimated processing time in seconds
          example: 45

    TradePageResponse:
      type: object
      required:
        - content
        - page
        - size
        - totalElements
        - totalPages
      properties:
        content:
          type: array
          items:
            $ref: '#/components/schemas/Trade'
        page:
          type: integer
          description: Current page number (0-based)
          example: 0
        size:
          type: integer
          description: Page size
          example: 20
        totalElements:
          type: integer
          description: Total number of trades
          example: 150
        totalPages:
          type: integer
          description: Total number of pages
          example: 8
        first:
          type: boolean
          description: Whether this is the first page
          example: true
        last:
          type: boolean
          description: Whether this is the last page
          example: false

    TradeStatusResponse:
      type: object
      required:
        - tradeId
        - status
        - timestamp
      properties:
        tradeId:
          type: string
          example: "T001"
        status:
          $ref: '#/components/schemas/TradeStatus'
        timestamp:
          type: string
          format: date-time
          description: Status update timestamp
          example: "2025-01-15T10:35:00Z"
        processingSteps:
          type: array
          items:
            $ref: '#/components/schemas/ProcessingStep'
        estimatedCompletion:
          type: string
          format: date-time
          description: Estimated completion time
          example: "2025-01-15T10:40:00Z"
        errorMessage:
          type: string
          description: Error details if status is FAILED

    ProcessingStep:
      type: object
      properties:
        stepName:
          type: string
          example: "VALIDATION"
        status:
          type: string
          enum: [PENDING, IN_PROGRESS, COMPLETED, FAILED]
        startTime:
          type: string
          format: date-time
        endTime:
          type: string
          format: date-time
        duration:
          type: integer
          description: Duration in milliseconds

    TradeBatch:
      type: object
      required:
        - batchId
        - fileName
        - uploadTime
        - status
        - totalTrades
      properties:
        batchId:
          type: string
          example: "batch_20250115_001"
        fileName:
          type: string
          example: "morning_trades.csv"
        uploadTime:
          type: string
          format: date-time
        status:
          type: string
          enum: [UPLOADING, PROCESSING, COMPLETED, FAILED]
        totalTrades:
          type: integer
          example: 150
        processedTrades:
          type: integer
          example: 148
        failedTrades:
          type: integer
          example: 2
        batchName:
          type: string
          example: "Morning Trading Session"

    BatchSummary:
      type: object
      properties:
        batchId:
          type: string
        totalTrades:
          type: integer
        statusBreakdown:
          type: object
          additionalProperties:
            type: integer
          example:
            SETTLED: 140
            SETTLING: 5
            FAILED: 3
        processingMetrics:
          $ref: '#/components/schemas/ProcessingMetrics'

    ProcessingMetrics:
      type: object
      properties:
        averageProcessingTime:
          type: number
          description: Average processing time in seconds
          example: 2.5
        throughputPerSecond:
          type: number
          example: 25.5
        errorRate:
          type: number
          description: Error rate as percentage
          example: 2.1

    SystemMetrics:
      type: object
      properties:
        uptime:
          type: integer
          description: System uptime in seconds
        totalTradesProcessed:
          type: integer
        currentProcessingRate:
          type: number
          description: Current trades per second
        kafkaMetrics:
          $ref: '#/components/schemas/KafkaMetrics'
        circuitBreakerStatus:
          type: object
          additionalProperties:
            type: string

    KafkaMetrics:
      type: object
      properties:
        totalMessagesProduced:
          type: integer
        totalMessagesConsumed:
          type: integer
        averageLatency:
          type: number
          description: Average message latency in milliseconds
        topicMetrics:
          type: object
          additionalProperties:
            $ref: '#/components/schemas/TopicMetrics'

    TopicMetrics:
      type: object
      properties:
        messageCount:
          type: integer
        partitionCount:
          type: integer
        replicationFactor:
          type: integer

    HealthResponse:
      type: object
      required:
        - status
        - timestamp
      properties:
        status:
          type: string
          enum: [UP, DOWN, DEGRADED]
          example: "UP"
        timestamp:
          type: string
          format: date-time
        components:
          type: object
          additionalProperties:
            $ref: '#/components/schemas/ComponentHealth'
        details:
          type: object
          description: Additional health details

    ComponentHealth:
      type: object
      properties:
        status:
          type: string
          enum: [UP, DOWN, UNKNOWN]
        details:
          type: object
          description: Component-specific health details

    ErrorResponse:
      type: object
      required:
        - error
        - message
        - timestamp
      properties:
        error:
          type: string
          description: Error category
          example: "VALIDATION_ERROR"
        message:
          type: string
          description: Human-readable error message
          example: "Invalid file format. Expected CSV file."
        details:
          type: array
          items:
            type: string
          description: Detailed error information
        timestamp:
          type: string
          format: date-time
        correlationId:
          type: string
          description: Request correlation ID for debugging
        path:
          type: string
          description: Request path where error occurred

  securitySchemes:
    ApiKeyAuth:
      type: apiKey
      in: header
      name: X-API-Key
      description: API key for authentication (optional for training)

security:
  - ApiKeyAuth: []
  - {} # Allow unauthenticated access for training purposes
```

## Component Details

### 1. Angular Frontend (UI Service)
**Purpose**: User interface for trade file processing and monitoring

**Key Features**:
- **File Upload**: Drag-and-drop CSV trade file upload with progress indicator
- **Trade Grid**: AG-Grid displaying trades with sorting, filtering, and pagination
- **Search & Filter**: Real-time search by trade ID, symbol, or status
- **Status Dashboard**: Real-time trade processing status updates
- **Error Handling**: Display validation errors and processing failures

**Implementation Focus**:
- Angular Material for UI components
- AG-Grid for data display with custom cell renderers
- WebSocket or Server-Sent Events for real-time updates
- File upload with validation (CSV format, size limits)
- Responsive design for different screen sizes

#### Real-Time Status Dashboard Implementation Details

**Dashboard Components Architecture**:
```typescript
// Status Dashboard Component Structure
interface DashboardData {
  totalTrades: number;
  processedTrades: number;
  pendingTrades: number;
  failedTrades: number;
  processingRate: number;
  currentBatchId?: string;
  lastUpdated: Date;
}

interface TradeStatusUpdate {
  tradeId: string;
  status: 'UPLOADED' | 'VALIDATED' | 'VATIDATION_FAILED' | 'SETTLED' | 'FAILED';
  timestamp: Date;
  errorMessage?: string;
  batchId?: string;
}
```

**Real-Time Communication Options**:

**Option 1: Server-Sent Events (SSE) - Recommended for Simplicity**
```typescript
// Angular Service
@Injectable()
export class StatusStreamService {
  private eventSource?: EventSource;
  
  connectToStatusStream(): Observable<TradeStatusUpdate> {
    return new Observable(observer => {
      this.eventSource = new EventSource('/api/trades/status/stream');
      
      this.eventSource.addEventListener('trade-status', (event) => {
        const update: TradeStatusUpdate = JSON.parse(event.data);
        observer.next(update);
      });

      this.eventSource.addEventListener('batch-progress', (event) => {
        const progress = JSON.parse(event.data);
        observer.next(progress);
      });

      this.eventSource.onerror = (error) => {
        observer.error(error);
      };
    });
  }
}
```

```java
// Spring Boot SSE Controller
@RestController
public class StatusStreamController {
    
    @GetMapping(value = "/api/trades/status/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamTradeStatus() {
        SseEmitter emitter = new SseEmitter(Long.MAX_VALUE);
        
        // Register emitter with status service
        statusBroadcastService.addEmitter(emitter);
        
        emitter.onCompletion(() -> statusBroadcastService.removeEmitter(emitter));
        emitter.onTimeout(() -> statusBroadcastService.removeEmitter(emitter));
        
        return emitter;
    }
}

@Service
public class StatusBroadcastService {
    private final Set<SseEmitter> emitters = ConcurrentHashMap.newKeySet();
    
    public void broadcastStatusUpdate(TradeStatusUpdate update) {
        List<SseEmitter> deadEmitters = new ArrayList<>();
        
        emitters.forEach(emitter -> {
            try {
                emitter.send(SseEmitter.event()
                    .name("trade-status")
                    .data(update));
            } catch (Exception e) {
                deadEmitters.add(emitter);
            }
        });
        
        emitters.removeAll(deadEmitters);
    }
}
```

**Option 2: WebSocket for Bidirectional Communication**
```typescript
// Angular WebSocket Service
@Injectable()
export class WebSocketService {
  private socket?: WebSocketSubject<any>;
  
  connect(): Observable<any> {
    if (!this.socket || this.socket.closed) {
      this.socket = new WebSocketSubject('ws://localhost:8080/ws/trades');
    }
    return this.socket.asObservable();
  }
  
  sendMessage(message: any) {
    this.socket?.next(message);
  }
}
```

**Dashboard UI Components**:

**Summary Cards Component**:
```typescript
@Component({
  selector: 'app-status-summary',
  template: `
    <div class="status-grid">
      <mat-card class="status-card total">
        <mat-card-content>
          <div class="status-number">{{dashboardData.totalTrades}}</div>
          <div class="status-label">Total Trades</div>
        </mat-card-content>
      </mat-card>
      
      <mat-card class="status-card processed">
        <mat-card-content>
          <div class="status-number">{{dashboardData.processedTrades}}</div>
          <div class="status-label">Processed</div>
          <mat-progress-bar [value]="getProcessedPercentage()"></mat-progress-bar>
        </mat-card-content>
      </mat-card>
      
      <mat-card class="status-card pending">
        <mat-card-content>
          <div class="status-number">{{dashboardData.pendingTrades}}</div>
          <div class="status-label">Pending</div>
        </mat-card-content>
      </mat-card>
      
      <mat-card class="status-card failed" [class.alert]="dashboardData.failedTrades > 0">
        <mat-card-content>
          <div class="status-number">{{dashboardData.failedTrades}}</div>
          <div class="status-label">Failed</div>
        </mat-card-content>
      </mat-card>
    </div>
  `
})
export class StatusSummaryComponent {
  @Input() dashboardData: DashboardData;
  
  getProcessedPercentage(): number {
    return this.dashboardData.totalTrades > 0 
      ? (this.dashboardData.processedTrades / this.dashboardData.totalTrades) * 100 
      : 0;
  }
}
```

**Real-Time Processing Chart**:
```typescript
@Component({
  selector: 'app-processing-chart',
  template: `
    <mat-card>
      <mat-card-header>
        <mat-card-title>Processing Rate</mat-card-title>
      </mat-card-header>
      <mat-card-content>
        <canvas #chart></canvas>
      </mat-card-content>
    </mat-card>
  `
})
export class ProcessingChartComponent implements OnInit, OnDestroy {
  @ViewChild('chart', { static: true }) chartRef!: ElementRef<HTMLCanvasElement>;
  private chart?: Chart;
  private subscription?: Subscription;
  
  ngOnInit() {
    this.initChart();
    this.subscribeToUpdates();
  }
  
  private initChart() {
    const ctx = this.chartRef.nativeElement.getContext('2d');
    this.chart = new Chart(ctx, {
      type: 'line',
      data: {
        labels: [],
        datasets: [{
          label: 'Trades/Second',
          data: [],
          borderColor: '#3f51b5',
          tension: 0.1
        }]
      },
      options: {
        responsive: true,
        scales: {
          y: {
            beginAtZero: true
          }
        },
        animation: {
          duration: 0 // Disable animation for real-time updates
        }
      }
    });
  }
  
  private subscribeToUpdates() {
    this.subscription = this.statusService.getProcessingRate()
      .subscribe(rate => {
        this.updateChart(rate);
      });
  }
  
  private updateChart(rate: number) {
    const now = new Date().toLocaleTimeString();
    const data = this.chart!.data;
    
    data.labels!.push(now);
    data.datasets[0].data.push(rate);
    
    // Keep only last 20 data points
    if (data.labels!.length > 20) {
      data.labels!.shift();
      data.datasets[0].data.shift();
    }
    
    this.chart!.update();
  }
}
```

**Activity Feed Component**:
```typescript
@Component({
  selector: 'app-activity-feed',
  template: `
    <mat-card class="activity-feed">
      <mat-card-header>
        <mat-card-title>Recent Activity</mat-card-title>
      </mat-card-header>
      <mat-card-content>
        <div class="activity-list" #scrollContainer>
          <div *ngFor="let activity of activities; trackBy: trackByFn" 
               class="activity-item"
               [ngClass]="getActivityClass(activity.status)">
            <div class="activity-time">{{activity.timestamp | date:'HH:mm:ss'}}</div>
            <div class="activity-content">
              <strong>{{activity.tradeId}}</strong> - {{getStatusMessage(activity)}}
            </div>
            <div class="activity-status">
              <mat-chip [color]="getStatusColor(activity.status)">
                {{activity.status}}
              </mat-chip>
            </div>
          </div>
        </div>
      </mat-card-content>
    </mat-card>
  `
})
export class ActivityFeedComponent implements OnInit {
  activities: TradeStatusUpdate[] = [];
  @ViewChild('scrollContainer') scrollContainer!: ElementRef;
  
  ngOnInit() {
    this.statusStreamService.connectToStatusStream()
      .subscribe(update => {
        this.addActivity(update);
      });
  }
  
  private addActivity(update: TradeStatusUpdate) {
    this.activities.unshift(update);
    
    // Keep only last 50 activities
    if (this.activities.length > 50) {
      this.activities = this.activities.slice(0, 50);
    }
    
    // Auto-scroll to top for new activities
    setTimeout(() => {
      this.scrollContainer.nativeElement.scrollTop = 0;
    });
  }
  
  getStatusMessage(activity: TradeStatusUpdate): string {
    switch (activity.status) {
      case 'UPLOADED': return 'File uploaded successfully';
      case 'VALIDATED': return 'Validation completed';
      case 'VALIDATION_FAILED': return 'Validation failed';
      case 'SETTLED': return 'Settlement completed';
      case 'FAILED': return activity.errorMessage || 'Processing failed';
      default: return 'Unknown status';
    }
  }
}
```

**Backend Status Publishing Integration**:

**Kafka Consumer for Status Updates**:
```java
@Component
public class StatusUpdateKafkaConsumer {
    
    @Autowired
    private StatusBroadcastService statusBroadcastService;
    
    @KafkaListener(topics = "trade-status-updates")
    public void handleStatusUpdate(TradeStatusUpdate update) {
        // Broadcast to all connected web clients
        statusBroadcastService.broadcastStatusUpdate(update);
        
        // Update dashboard aggregates
        dashboardService.updateMetrics(update);
    }
}
```

**Service Layer for Status Management**:
```java
@Service
public class TradeStatusService {
    
    public void publishStatusUpdate(String tradeId, TradeStatus status, String errorMessage) {
        TradeStatusUpdate update = TradeStatusUpdate.builder()
            .tradeId(tradeId)
            .status(status)
            .timestamp(Instant.now())
            .errorMessage(errorMessage)
            .build();
        
        // Publish to Kafka for other services
        kafkaTemplate.send("trade-status-updates", update);
        
        // Broadcast to web clients immediately
        statusBroadcastService.broadcastStatusUpdate(update);
    }
}
```

**Performance Considerations**:
- Use throttling/debouncing for high-frequency updates
- Implement client-side caching for dashboard metrics
- Consider pagination for activity feed with infinite scroll
- Use WebSocket heartbeat to detect disconnected clients
- Implement graceful reconnection with missed event replay

**Sample Trade CSV Format**:
```csv
tradeId,symbol,quantity,price,side,traderId,timestamp
T001,AAPL,100,150.25,BUY,trader1,2025-01-15T10:30:00Z
T002,GOOGL,50,2800.50,SELL,trader2,2025-01-15T10:31:00Z
```

### 2. Trade Service (Spring Boot)
**Purpose**: Initial trade processing, validation, and event publishing

**Key Features**:
- **File Upload Endpoint**: Accept and validate trade files
- **Trade Query APIs**: REST endpoints for trade data retrieval
- **Request Validation**: Input validation and sanitization
- **File Processing**: Parse CSV files and extract trade records
- **Basic Validation**: Format validation, required fields, business rules
- **Event Publishing**: Publish validated trades to Kafka topics
- **Idempotency Control**: Prevent duplicate file processing
- **Request Correlation**: Handle request-reply patterns
- **Status Monitoring**: Real-time trade processing status


**REST Endpoints**:
```
POST /api/trades/upload       - Upload trade file
GET  /api/trades              - Get all trades (paginated)
GET  /api/trades/{id}         - Get specific trade
GET  /api/trades/status/{id}  - Get trade processing status
GET  /api/health              - Health check
```

**Implementation Patterns**:
- Request-Reply pattern for synchronous trade queries
- Request timeout handling (5-10 seconds)
- Correlation ID propagation

**Processing Flow**:
1. Receive file upload request
2. Parse CSV and validate format
3. Persist each trade item in DB
4. Publish trade_created event to trade-events Kafka topic
5. Return processing confirmation with correlation ID
6. Consume trade_created event from trade-events Kafka topic
7. Apply business validation rules
8. Update validation status for each trade item in DB
9. Publish trade_validated events to trade-events Kafka topic (if validation succeeded)
10. Notify UI through SSE Emitter 
11. Consume settlement_completed or settlement_failed events from settlement-events Kafka topic
12. Update settlement status for each trade item in DB
13. Notify UI through SSE Emitter

**Kafka Topics Produced**:
- `trade-events`: Validated trade records
- `settlement-events`: Settlement processing requests

**Validation Rules**:
- Trade ID must be unique
- Quantity must be positive
- Price must be valid decimal
- Symbol must exist in reference data
- Trader ID must be valid


**Database Schema**:
```sql
-- Trades table
CREATE TABLE trades (
    trade_id VARCHAR(50) PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    quantity INTEGER NOT NULL,
    price DECIMAL(10,2) NOT NULL,
    side VARCHAR(4) NOT NULL,
    trader_id VARCHAR(50) NOT NULL,
    trade_date TIMESTAMP NOT NULL,
    settlement_date TIMESTAMP,
    settlement_amount DECIMAL(15,2),
    status VARCHAR(20) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Outbox table for transactional outbox pattern
CREATE TABLE outbox_events (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    aggregate_id VARCHAR(50) NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    event_data TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    processed_at TIMESTAMP NULL
);
```

### 3. Settlement Service (Spring Boot)
**Purpose**: Trade settlement processing with persistence

**Key Features**:
- **Settlement Logic**: Calculate settlement amounts and dates
- **Market Data Integration**: Enrich trades with current market prices
- **Persistence**: Store processed trades in H2 database
- **Settlement Status**: Track settlement workflow states
- **Error Handling**: Dead letter queue for failed settlements

**Processing Flow**:
1. Consume trade_pending events from trade-events Kafka topic
2. Validate trade data and apply business rules
3. Enrich with market data (simulated)
4. Calculate settlement details
5. Persist to database
6. Publish settlement confirmation or failure through settlement_completed or settlement_failed event on settlement-events Kafka topic

**Database Schema**:
```sql
-- Trades table
CREATE TABLE trades (
    trade_id VARCHAR(50) PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    quantity INTEGER NOT NULL,
    price DECIMAL(10,2) NOT NULL,
    side VARCHAR(4) NOT NULL,
    trader_id VARCHAR(50) NOT NULL,
    trade_date TIMESTAMP NOT NULL,
    settlement_date TIMESTAMP,
    settlement_amount DECIMAL(15,2),
    status VARCHAR(20) NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Outbox table for transactional outbox pattern
CREATE TABLE outbox_events (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    aggregate_id VARCHAR(50) NOT NULL,
    event_type VARCHAR(100) NOT NULL,
    event_data TEXT NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    processed_at TIMESTAMP NULL
);
```

## Asynchronous Communication Patterns Implementation

### A. Request-Reply Pattern
**Implementation**:
- Use correlation IDs in Kafka message headers
- Maintain pending request cache with CompletableFuture
- Implement timeout handling (default 30 seconds)
- Create reply topics: `settlement-response`, `validation-response`

**Sample Code Structure**:
```java
@Service
public class RequestReplyService {
    private final Map<String, CompletableFuture<String>> pendingRequests = new ConcurrentHashMap<>();
    
    public CompletableFuture<String> sendRequest(String request) {
        String correlationId = UUID.randomUUID().toString();
        CompletableFuture<String> future = new CompletableFuture<>();
        pendingRequests.put(correlationId, future);
        
        // Send request with correlation ID
        kafkaTemplate.send("trade-request", correlationId, request);
        
        // Set timeout
        scheduler.schedule(() -> {
            CompletableFuture<String> removed = pendingRequests.remove(correlationId);
            if (removed != null && !removed.isDone()) {
                removed.completeExceptionally(new TimeoutException("Request timeout"));
            }
        }, 30, TimeUnit.SECONDS);
        
        return future;
    }
}
```

### B. Idempotency Pattern
**Implementation**:
- **Producer**: Redis-based request deduplication using hash of request content
- **Consumer**: Database + Redis for message processing deduplication
- Use message ID + consumer group for uniqueness
- TTL-based cleanup of idempotency keys

**Key Components**:
- IdempotencyService with Redis integration
- Message fingerprinting using SHA-256
- Configurable TTL (default 24 hours)
- Atomic operations for check-and-set

### C. Circuit Breaker Pattern
**Implementation**:
- Use Resilience4j library
- Configure failure threshold: 5 failures in 10 requests
- Open state duration: 60 seconds
- Half-open state: Allow 3 test requests
- Fallback methods for graceful degradation

**Configuration**:
```yaml
resilience4j:
  circuitbreaker:
    instances:
      settlement-service:
        failure-rate-threshold: 50
        wait-duration-in-open-state: 60s
        sliding-window-size: 10
        minimum-number-of-calls: 5
```

### D. Retry with Exponential Backoff
**Implementation**:
- Maximum retry attempts: 3
- Initial delay: 1 second
- Multiplier: 2.0
- Maximum delay: 10 seconds
- Jitter to prevent thundering herd

**Retry Strategies**:
- Transient failures: Full exponential backoff
- Validation errors: No retry
- Timeout errors: Linear backoff

### E. Dead Letter Queue Pattern
**Implementation**:
- Separate DLQ topics: `trade-dlq`, `settlement-dlq`
- Maximum retry attempts before DLQ routing
- DLQ consumer for manual inspection and reprocessing
- Error classification and routing rules

**DLQ Topics**:
- `trade-validation-dlq`: Failed validation messages
- `settlement-processing-dlq`: Failed settlement messages
- `general-dlq`: All other failures

### F. Transactional Outbox Pattern
**Implementation**:
- Outbox table in same database as business data
- Background polling service (every 5 seconds)
- Atomic transaction: business data + outbox entry
- At-least-once delivery guarantee
- Duplicate detection in consumers

**Outbox Polling Service**:
```java
@Scheduled(fixedDelay = 5000)
public void publishOutboxEvents() {
    List<OutboxEvent> unpublishedEvents = outboxRepository.findUnpublished();
    
    for (OutboxEvent event : unpublishedEvents) {
        try {
            kafkaTemplate.send(event.getEventType(), event.getEventData());
            outboxRepository.markAsProcessed(event.getId());
        } catch (Exception e) {
            log.error("Failed to publish outbox event: {}", event.getId(), e);
        }
    }
}
```

## 2-Week Implementation Timeline

### Week 1: Foundation & Core Services
**Days 1-2: Project Setup & Architecture**
- Set up multi-module Spring Boot project
- Configure Kafka, Redis, and H2
- Implement basic service structure
- Create database schemas

**Days 3-4: Trade Service Development**
- File upload and parsing
- Basic validation logic
- Kafka producer implementation
- Unit tests

**Days 5-7: Settlement Service Development**
- Kafka consumers
- Settlement processing logic
- Database persistence
- Integration tests

### Week 2: Patterns & Frontend
**Days 8-9: Async Patterns Implementation**
- Request-Reply pattern
- Idempotency implementation
- Circuit Breaker configuration
- Retry mechanisms

**Days 10-11: Advanced Patterns**
- Dead Letter Queue setup
- Transactional Outbox pattern
- Error handling improvements

**Days 12-14: Frontend & Integration**
- Angular application development
- API Gateway completion
- End-to-end testing
- Documentation and demo preparation

## Success Criteria

### Functional Requirements
✅ File upload and processing working end-to-end
✅ Trade validation and settlement logic implemented
✅ Real-time status updates in UI
✅ Data persistence and retrieval working
✅ Search and sorting functionality in grid

### Non-Functional Requirements
✅ All 6 async patterns implemented and demonstrable
✅ Error scenarios handled gracefully
✅ System resilient to component failures
✅ Performance acceptable for demo data (1000+ trades)
✅ Code quality with unit tests (>70% coverage)

## Demo Scenarios

### Happy Path Demo
1. Upload sample trade CSV file (100 trades)
2. Show real-time processing in UI
3. Demonstrate search and filtering
4. Show settlement status updates
5. Query specific trade details

### Error Handling Demo
1. Upload invalid CSV format
2. Submit duplicate trades (idempotency)
3. Simulate service failure (circuit breaker)
4. Show DLQ message handling
5. Demonstrate retry mechanisms

### Performance Demo
1. Upload larger file (1000+ trades)
2. Show concurrent processing
3. Demonstrate system resilience
4. Monitor processing metrics

## Learning Outcomes

By completing this project, the development team will gain hands-on experience with:

- **Event-driven architecture** design and implementation
- **Kafka** for reliable message processing
- **Microservices** communication patterns
- **Error handling** and resilience patterns
- **Spring Boot** advanced features
- **Angular** enterprise application development
- **Testing strategies** for distributed systems
- **Performance monitoring** and observability

This comprehensive training program provides a realistic financial domain problem while ensuring all required patterns are implemented and understood within the 2-week timeframe.