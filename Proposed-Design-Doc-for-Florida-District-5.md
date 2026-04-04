# Kafka Location-Based Event Ingestion Workflow - Design Document

**Version:** 1.0  
**Date:** March 27, 2026  
**Status:** Draft - Awaiting Approval  
**Author:** Design Review  

---

## Table of Contents

1. [Overview & Problem Statement](#overview--problem-statement)
2. [Solution Description](#solution-description)
3. [Features & Capabilities](#features--capabilities)
4. [How It Works](#how-it-works)
5. [Architecture Diagram](#architecture-diagram)
6. [Assumptions](#assumptions)
7. [Implementation Plan](#implementation-plan)
8. [Code Structure & File Changes](#code-structure--file-changes)
9. [Configuration](#configuration)
10. [Error Handling & Notifications](#error-handling--notifications)
11. [Deployment & Operations](#deployment--operations)

---

## Overview & Problem Statement

### Current State
The existing `DeviceEventLogWorkflow` follows a pull-based model:
- Downloads event logs from devices via HTTP
- Processes one device at a time with many location attachments to each device
- Runs on a schedule (e.g., every 15 minutes)
- Is not suitable for real-time, continuous event ingestion

### New Requirement
Need to ingest events from a Kafka message bus where:
- **Single Device** publishes to Kafka
- **Many Location Identifiers** are attached to each event (inverted relationship)
- Events arrive **continuously** in real-time
- System must stay **always running** and responsive
- Must handle **high-throughput** load without data loss

### Business Goal
Transition from batch, device-centric polling to continuous, location-centric event streaming for lower latency and better real-time visibility.

---

## Solution Description

A new workflow called `KafkaLocationEventWorkflow` will:

1. **Continuously consume** events from a Kafka message bus (24/7/365)
2. **Decode** each Kafka event into standardized `EventLogModel` objects
3. **Batch events by location identifier** (not device) for efficient processing
4. **Archive/compress** batches before storage
5. **Persistence** to database with bulk write optimization
6. **Monitor & alert** on critical failures (Kafka disconnect, decode failures, database write failures)
7. **Scale horizontally** to handle thousands of events per second

### What Changes from Current Workflow

| Aspect | Current (Device) | New (Location) |
|--------|------------------|----------------|
| **Data Source** | HTTP from devices | Kafka message bus |
| **Input Model** | Device object | KafkaEvent with LocationIdentifier(s) |
| **Batching Strategy** | Batch by device | Batch by location identifier |
| **Execution Model** | Scheduled runs | Continuous background service |
| **Failure Mode** | Retries on next schedule | Immediate alert + retry |
| **Scalability** | One device per workflow run | Infinite locations in single workflow |
| **Latency** | 15+ minutes (schedule interval) | <5 seconds (batch timeout) |

---

## Features & Capabilities

### ✅ Core Features

1. **Continuous Kafka Consumption**
   - Automatically connects to Kafka broker on startup
   - Maintains persistent connection with automatic reconnection on failure
   - Consumes from configurable topic and consumer group
   - Handles backpressure gracefully (throttles if downstream is slow)

2. **Location-Based Batching**
   - Groups events by `LocationIdentifier` before batching
   - Configurable batch size (e.g., 50000 events per location) (This is set in the secrets DeviceEventLoggingConfiguration.BatchSize)
   - Configurable batch timeout (e.g., 3 min max wait)
   - Partial batch flush if timeout reached (prevents data staleness)

3. **High-Throughput Processing**
   - Parallel decode workers (configurable, default 50)
   - Parallel archive/compression workers (configurable, default 20)
   - Single database writer with connection pooling (prevents deadlocks)
   - Designed to handle 100,000+ events/second in bursts

4. **Intelligent Error Handling**
   - Dead-letter queue for failed decodes (prevents poison pill messages)
   - Automatic retry with exponential backoff
   - Independent failure tracking per step
   - Graceful degradation (continues processing despite individual failures)

5. **Email Notifications**
   - Alerts on Kafka connection loss
   - Alerts on decode failures (above threshold)
   - Alerts on database write failures
   - Reuses existing `IWatchdogEmailService` infrastructure
   - Configurable alert recipients and thresholds

6. **24/7 Operation**
   - Runs as `BackgroundService` (hosted service in ASP.NET Core)
   - Starts automatically when application starts
   - Graceful shutdown with pending event completion
   - Health checks for monitoring
   - Suitable for deployment as Docker container, Windows Service, or Kubernetes pod

### ✅ Non-Destructive to Current System

- New workflow runs **independently** of existing `DeviceEventLogWorkflow`
- No changes to device-based workflow logic
- Can coexist in same application or separate microservice
- Minimal changes to existing classes (`Archive`, `Save` steps)

---

## How It Works

### Message Flow

```
┌─────────────────────────────────────────────────────────────────┐
│ Kafka Event (KafkaEvent)                                        │
│ {                                                               │
│   "signalId": "LOC-123",                                        │
│   "timestamp": "2026-03-27T14:30:00Z",                          │
│   "eventCode": "..."                                            │
│   "eventParam": "..."                                           │
│ }                                                               │
└──────────────────┬──────────────────────────────────────────────┘
                   │
                   ▼
        ┌──────────────────────┐
        │  Kafka Consumer      │ (Continuous listener)
        │  1-3 consumers       │ (Configurable parallelism)
        └──────────────────────┘
                   │
                   ▼
        ┌──────────────────────┐
        │ Decode Event         │ (Parse & validate)
        │ 50 parallel workers  │ (Configurable)
        │ Dead-letter on fail  │
        └──────────────────────┘
                   │
                   ▼
        ┌──────────────────────┐
        │ Batch by Location    │ (Group LocationId)
        │ 1000 events/batch    │ (Configurable)
        │ 5 second timeout     │ (Configurable)
        └──────────────────────┘
                   │
                   ▼
        ┌──────────────────────┐
        │ Archive/Compress     │ (Reduce storage)
        │ 20 parallel workers  │ (Configurable)
        └──────────────────────┘
                   │
                   ▼
        ┌──────────────────────┐
        │ Save to Database     │ (Bulk insert)
        │ 1 writer + pool      │ (Prevent DB deadlocks)
        │ Alert on failure     │
        └──────────────────────┘
                   │
                   ▼
        ┌──────────────────────┐
        │ CompressedEventLog   │
        │ (Persisted)          │
        └──────────────────────┘
```

### Event Processing Timeline (Example)

```
Time    Event           Action
────────────────────────────────────────────
00:00   Event 1 arrives → Decode → Batching queue (Location-A)
00:01   Event 2 arrives → Decode → Batching queue (Location-A)
00:02   Event 3 arrives → Decode → Batching queue (Location-B)
...
04:58   Batch of 1000 for Location-A fills → Archive → Save (DB write 1)
04:59   Batch of 1000 for Location-B fills → Archive → Save (DB write 2)
05:00   Timeout reached for Location-C (950 events) → Flush → Save (DB write 3)

Result: 3 database writes for ~2,950 events (vs 2,950 individual writes)
        Compression ratio: ~40% for typical event logs
```

### Continuous Operation Lifecycle

```
┌─────────────────────────────────────────────────────────────────┐
│ Application Startup                                             │
└─────────────────────┬───────────────────────────────────────────┘
                      │
                      ▼
        ┌──────────────────────────────────┐
        │ KafkaLocationEventHostedService  │
        │ starts as BackgroundService      │
        └──────────────────┬───────────────┘
                           │
                           ▼
              ┌────────────────────────┐
              │ Workflow instantiated  │
              │ & started              │
              └────────────────────────┘
                           │
                           ▼
              ┌────────────────────────────────┐
              │ Kafka Consumer connects        │
              │ Subscribes to topic            │
              │ Begins listening for events    │
              └────────────────────┬───────────┘
                                   │
                    ┌──────────────┴──────────────┐
                    │                             │
                    ▼                             ▼
        ┌────────────────────┐      ┌────────────────────────┐
        │ Events flow in     │      │ Graceful Shutdown      │
        │ continuously       │      │ (App stops)            │
        │ 24/7               │      │ Workflow completes     │
        │                    │      │ pending events         │
        │ (repeat forever)   │◄─────┤ then closes            │
        └────────────────────┘      └────────────────────────┘
```

---

## Architecture Diagram

### Component Relationships

```
┌─────────────────────────────────────────────────────────────────┐
│                    ASP.NET Core Application                     │
│                                                                 │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │ Hosted Services / Background Tasks                       │   │
│  │                                                          │   │
│  │  ┌────────────────────────────────────────────────────┐  │   │
│  │  │ KafkaLocationEventHostedService                    │  │   │
│  │  │ - Starts on app startup                            │  │   │
│  │  │ - Manages workflow lifecycle                       │  │   │
│  │  │ - Handles graceful shutdown                        │  │   │
│  │  └───────────┬────────────────────────────────────────┘  │   │
│  │             │                                            │   │
│  │             ▼                                            │   │
│  │  ┌────────────────────────────────────────────────────┐  │   │
│  │  │ KafkaLocationEventWorkflow                         │  │   │
│  │  │ - Input: ActionBlock<KafkaEvent>                   │  │   │
│  │  │ - Steps: Decode → Batch → Archive → Save           │  │   │
│  │  │ - Output: ChannelWriter<CompressedEventLogBase>    │  │   │
│  │  └────────────────────────────────────────────────────┘  │   │
│  │                                                          │   │
│  │  ┌────────────────────────────────────────────────────┐  │   │
│  │  │ KafkaHealthMonitor                                │  │   │
│  │  │ - Periodic connection checks                      │  │   │
│  │  │ - Sends email alerts on disconnect                │  │   │
│  │  └────────────────────────────────────────────────────┘  │   │
│  └──────────────────────────────────────────────────────────┘   │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │ Workflow Steps (TPL Dataflow)                            │   │
│  │                                                           │   │
│  │  ┌─────────┐  ┌─────────┐  ┌──────────┐  ┌────────┐    │   │
│  │  │ Decode  │→ │ Batch   │→ │ Archive  │→ │ Save   │    │   │
│  │  │         │  │ Location│  │          │  │        │    │   │
│  │  │ 50 par  │  │ 1000 sz │  │ 20 par   │  │ 1 par  │    │   │
│  │  └─────────┘  └─────────┘  └──────────┘  └────────┘    │   │
│  │                                                           │   │
│  └──────────────────────────────────────────────────────────┘   │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │ External Services (Injected)                             │   │
│  │                                                           │   │
│  │  ┌─────────────────────┐  ┌──────────────────────────┐  │   │
│  │  │ IWatchdogEmailSvc   │  │ IEventLogRepository      │  │   │
│  │  │ - Send alerts       │  │ - Bulk upsert            │  │   │
│  │  └─────────────────────┘  └──────────────────────────┘  │   │
│  │                                                           │   │
│  │  ┌──────────────────────────────────────────────────┐   │   │
│  │  │ Configuration / Options                          │   │   │
│  │  │ - KafkaLocationWorkflowEmailOptions              │   │   │
│  │  │ - KafkaLocationWorkflowOptions                   │   │   │
│  │  │ - Batching configuration                         │   │   │
│  │  └──────────────────────────────────────────────────┘   │   │
│  │                                                           │   │
│  └──────────────────────────────────────────────────────────┘   │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘

                            External Systems
                                  │
                  ┌───────────────┼───────────────┐
                  │               │               │
                  ▼               ▼               ▼
            ┌──────────┐    ┌──────────┐   ┌──────────────┐
            │ Kafka    │    │Database  │   │Email Server  │
            │Broker    │    │(SQL/     │   │(SMTP)        │
            │          │    │ MySQL/   │   │              │
            │(Events)  │    │Oracle)   │   │              │
            └──────────┘    └──────────┘   └──────────────┘
```

---

## Assumptions

> **NOTE:** The following assumptions must be validated before proceeding with implementation.

### Data & Format Assumptions

1. **Kafka Event Structure**
   - Kafka events will be JSON-formatted strings in UTF-8 encoding
   - Each event contains a `LocationIdentifier` field (string, required)
   - Each event contains decoded or semi-decoded event data (not binary)
   - Events are idempotent (safe to process twice if de-duplication fails)

2. **Location Identifier Consistency**
   - `LocationIdentifier` values are consistent across events (same format/encoding)
   - No null or whitespace-only location identifiers
   - Location identifiers exist in the reference database OR can be updated/created on first reference

3. **EventLogModel Compatibility**
   - Kafka events can be decoded into existing `EventLogModelBase` derivatives
   - No new event types required that aren't already handled by current decoders
   - Existing `IEventLogImporter` can handle Kafka event format (may need thin wrapper)

### Infrastructure Assumptions

4. **Kafka Availability & Retention**
   - Kafka cluster is stable and available 99.9% of the time during operation
   - Kafka broker configuration supports consumer groups and offset tracking
   - **Topic retention configured to at least 7 days** (prevents data loss if service down)
   - Kafka consumer group offsets persist in `__consumer_offsets` topic
   - Kafka is accessible on configured bootstrap servers with authentication (if needed)

5. **Database Idempotency & Upserts**
   - **CRITICAL: `IEventLogRepository.Upsert()` must be idempotent**
   - Database uses MERGE/INSERT...ON CONFLICT to prevent duplicate writes
   - Keyed by (LocationIdentifier, EventTimestamp, DeviceId) ensures no duplicates
   - Batch upsert can be safely re-executed without data corruption
   - Database can handle 10-20 bulk insert operations per second
   - No schema changes required to existing `CompressedEventLogBase` or related tables

6. **Email Service**
   - Existing `IWatchdogEmailService` can be reused for alert notifications
   - SMTP server is stable and accessible
   - Email recipients configured in application settings

### Deployment Assumptions

7. **Continuous Hosting**
   - Application will be hosted in a container (Docker) or process manager (Windows Service)
   - Deployment platform supports `IHostedService` (ASP.NET Core 6+)
   - Application restart policies are configured for automatic recovery on crash
   - Can run as a standalone service or embedded in larger application

8. **Resource Availability**
   - Server has sufficient CPU cores for parallel workers (cores / 2 = decode parallelism)
   - Memory budget of 500MB-2GB for runtime + batching queues
   - Network bandwidth sufficient for Kafka event throughput + database writes

### Operational Assumptions

9. **Monitoring & Observability**
   - Health check endpoint available for orchestration platforms
   - Application logging configured and centralized
   - Email alerts received and monitored by operations team
   - Metrics exposed via health checks or Application Insights (optional)

10. **Graceful Shutdown**
    - Application has 30-60 second timeout to complete pending operations
    - Pending event batches will be flushed to database during shutdown
    - No external cleanup needed (database, Kafka handles its own cleanup)

### Load Assumptions

11. **Expected Event Volume**
    - Expects 1,000-100,000 events per second sustained throughput
    - Spike tolerance of 500,000+ events/second for brief periods
    - Average event size: 200-500 bytes
    - Location count: 100-10,000 distinct locations

12. **Batch Characteristics**
    - Average batch size will be 500-1000 events (before reaching timeout)
    - Batch timeout of 5 seconds is acceptable latency tradeoff
    - Some locations may reach batch limit faster than others (expected)

---

## Implementation Plan

### Phase 1: Core Workflow Implementation

**Deliverables:**
- `KafkaLocationEventWorkflow` class
- `DecodeKafkaEventsWithErrorTracking` step
- `BatchByLocationId` step
- `KafkaLocationEventHostedService` for continuous operation

**Dependencies:**
- Kafka consumer library (`Confluent.Kafka` or equivalent)
- Existing `ArchiveDataEvents` and `SaveArchivedEventLogs` classes (reused)

**Configuration Required:**
- Kafka broker address
- Topic name
- Consumer group ID
- Batch size and timeout

### Phase 2: Error Handling & Monitoring

**Deliverables:**
- `KafkaHealthMonitor` service
- Error wrapper classes for each workflow step
- Email alert integration
- Dead-letter queue handling

**Configuration Required:**
- Email recipient addresses
- Alert thresholds (e.g., alert after 3 consecutive DB failures)
- Health check interval

### Phase 3: Deployment & Testing

**Deliverables:**
- Dockerfile for containerized deployment
- Docker Compose configuration
- Health check endpoint
- Integration tests

**Testing Scope:**
- Unit tests for each workflow step
- Integration tests with test Kafka broker
- Load testing (10K, 100K, 500K events/sec)
- Failure scenario testing (Kafka disconnect, DB timeout, malformed events)

### Phase 4: Documentation & Handoff

**Deliverables:**
- Operational runbook
- Configuration guide
- Troubleshooting guide
- Performance tuning guide

---

## Code Structure & File Changes

### New Files to Create

```
Infrastructure/
├── Workflows/
│   └── KafkaLocationEventWorkflow.cs (NEW)
│       - Orchestrates the entire pipeline
│       - Links all workflow steps
│       - Configurable parallelism & batching
│
├── WorkflowSteps/
│   ├── DecodeKafkaEventsWithErrorTracking.cs (NEW)
│   │   - Decodes Kafka events into EventLogModel
│   │   - Sends errors to dead-letter queue
│   │   - Email alert on threshold
│   │
│   ├── BatchByLocationId.cs (NEW)
│   │   - Groups events by LocationIdentifier
│   │   - Configurable batch size & timeout
│   │   - Partial flush on timeout
│   │
│   ├── SaveWithErrorNotification.cs (NEW)
│   │   - Wraps existing SaveArchivedEventLogs
│   │   - Tracks consecutive failures
│   │   - Email alerts on DB failures
│   │   - CRITICAL: Commits Kafka offsets AFTER successful DB write
│   │   - Handles dead-letter routing for permanent failures
│   │   - Detects idempotent duplicates (already in DB)
│
├── HostedServices/
│   ├── KafkaLocationEventHostedService.cs (NEW)
│   │   - BackgroundService for continuous operation
│   │   - Manages workflow lifecycle
│   │   - Graceful shutdown handling
│   │
│   └── KafkaHealthMonitor.cs (NEW)
│       - Periodic connection health checks
│       - Alerts on Kafka disconnect
│       - Tracks uptime metrics
│
└── Models/
    ├── KafkaEvent.cs (NEW)
    │   - Kafka message format
    │   - Location identifier
    │   - Event payload
    │
    ├── KafkaLocationWorkflowOptions.cs (NEW)
    │   - Kafka configuration
    │   - Batching configuration
    │   - Parallelism configuration
    │
    └── KafkaLocationWorkflowEmailOptions.cs (NEW)
        - Email recipient configuration
        - Alert threshold configuration
        - Alert type toggles
```

### Existing Files to Modify (MINIMAL)

```
Infrastructure/
└── WorkflowSteps/
    ├── ArchiveDataEvents.cs
    │   - CHANGE: Update generic type from Device to LocationIdentifier
    │   - LOGIC: Stays the same (compresses events)
    │
    └── SaveArchivedEventLogs.cs
        - NO CHANGE: Works with any model type
        - Works as-is with CompressedEventLogBase
```

### Reused Files (NO CHANGES)

```
Infrastructure/WorkflowSteps/
├── ArchiveDataEvents.cs ✓ Reusable
└── SaveArchivedEventLogs.cs ✓ Reusable

Application/Services/
└── IWatchdogEmailService.cs ✓ Reused for alerts
```

### New Configuration Files

```
appsettings.json (configuration additions):
{
  "KafkaLocationWorkflow": {
    "Kafka": {
      "BootstrapServers": "kafka:9092",
      "Topic": "device-events",
      "ConsumerGroupId": "location-ingestion-v1",
      "ConsumerCount": 3
    },
    "Batching": {
      "BatchSize": 1000,
      "TimeoutSeconds": 5
    },
    "Parallelism": {
      "DecodeWorkers": 50,
      "ArchiveWorkers": 20,
      "SaveWorkers": 1
    },
    "EmailNotifications": {
      "EmailOnKafkaDisconnect": true,
      "EmailOnDecodeFail": true,
      "EmailOnDatabaseFail": true,
      "DefaultEmailAddress": "atspm@avenueconsultants.com",
      "AdminEmails": ["atspm@avenueconsultants.com", "ops-team@example.com"],
      "FailureThresholdForAlert": 3
    }
  }
}
```

---

## Configuration

### Kafka Configuration

```json
{
  "KafkaLocationWorkflow": {
    "Kafka": {
      "BootstrapServers": "kafka:9092",
      "Topic": "device-events",
      "ConsumerGroupId": "location-ingestion-v1",
      "ConsumerCount": 3,
      "SecurityProtocol": "PlainText",
      "FetchBatchSize": 100,
      "SessionTimeoutMs": 30000,
      "HeartbeatIntervalMs": 10000,
      "AutoOffsetReset": "earliest",
      "EnableAutoCommit": false
    }
  }
}
```

**Configuration Details:**
- `BootstrapServers`: Comma-separated list of Kafka broker addresses
- `Topic`: Kafka topic containing device events
- `ConsumerGroupId`: Consumer group for offset tracking
- `ConsumerCount`: Number of concurrent Kafka consumers (tune to topic partitions)
- `SecurityProtocol`: PlainText, SASL_SSL, etc. (based on Kafka security)
- `FetchBatchSize`: Messages fetched per poll (tradeoff latency vs throughput)
- **`AutoOffsetReset: "earliest"`** ⭐ Start from beginning if offsets lost
- **`EnableAutoCommit: false`** ⭐ CRITICAL - Manually commit after successful DB write
- `SessionTimeoutMs`: 30 seconds before consumer considered dead and rebalanced
- `HeartbeatIntervalMs`: Heartbeat frequency to prove liveness

### Batching Configuration

```json
{
  "KafkaLocationWorkflow": {
    "Batching": {
      "BatchSize": 1000,
      "TimeoutSeconds": 5
    }
  }
}
```

**Configuration Details:**
- `BatchSize`: Number of events per batch (larger = fewer DB writes, more memory)
- `TimeoutSeconds`: Max time to wait before flushing partial batch

**Tuning Guidance:**
- **Low latency (< 5s)**: BatchSize=500, Timeout=2
- **Balanced (< 10s)**: BatchSize=1000, Timeout=5
- **High throughput**: BatchSize=5000, Timeout=10

### Parallelism Configuration

```json
{
  "KafkaLocationWorkflow": {
    "Parallelism": {
      "DecodeWorkers": 50,
      "ArchiveWorkers": 20,
      "SaveWorkers": 1
    }
  }
}
```

**Configuration Details:**
- `DecodeWorkers`: Parallel threads decoding (set to CPU cores * 2)
- `ArchiveWorkers`: Parallel threads compressing (set to CPU cores * 2)
- `SaveWorkers`: Keep at 1 (prevents DB deadlocks with multiple writers)

**Tuning Guidance:**
- **CPU-bound decoding**: Increase DecodeWorkers to CPU cores
- **Disk I/O for archives**: Increase ArchiveWorkers if using local disk
- **DB throughput**: Increase SaveWorkers only with connection pooling tuning

### Email Notification Configuration

```json
{
  "KafkaLocationWorkflow": {
    "EmailNotifications": {
      "EmailOnKafkaDisconnect": true,
      "EmailOnDecodeFail": true,
      "EmailOnDatabaseFail": true,
      "DefaultEmailAddress": "atspm@avenueconsultants.com",
      "AdminEmails": [
        "atspm@avenueconsultants.com",
        "ops-team@example.com"
      ],
      "FailureThresholdForAlert": 3
    }
  }
}
```

**Configuration Details:**
- `EmailOnKafkaDisconnect`: Send alert when Kafka connection is lost
- `EmailOnDecodeFail`: Send alert when decode errors exceed threshold
- `EmailOnDatabaseFail`: Send alert when database write errors exceed threshold
- `AdminEmails`: Recipients for alerts (should be distribution list)
- `FailureThresholdForAlert`: Number of consecutive failures before alerting

---

## Error Handling & Notifications

### Error Handling Strategy

| Error Type | Occurrence | Handling | Recovery | Alert? |
|-----------|-----------|----------|----------|--------|
| **Kafka Connection Loss** | Broker down, network issue | Automatic reconnect with exponential backoff | Broker/network restored | ✅ Email immediately |
| **Malformed Kafka Event** | Bad JSON, missing fields | Send to dead-letter topic | Manual inspection | ✅ After 10 consecutive |
| **Decode Failure** | Event doesn't match schema | Log error, send to dead-letter queue | Manual inspection | ✅ After 3 consecutive |
| **Batch Timeout** | No events for 5 seconds | Flush partial batch to DB | Normal (data loss prevention) | ❌ None |
| **Database Connection Timeout** | DB unavailable | Retry with exponential backoff | DB service restored | ✅ After 3 failures |
| **Database Write Failure** | Foreign key error, constraint violation | Log error, do NOT retry (would perpetually fail) | Investigate schema/data issue | ✅ Immediately |
| **Memory Exhaustion** | Too many batches queued | Backpressure (Kafka consumer pauses) | Downstream processing catches up | ✅ Critical alert |

---

## Kafka Offset Management & Recovery

### How Far Back Do We Look If Kafka Goes Down?

**Short Answer:** Depends on consumer group offset state and Kafka topic retention policy.

### Consumer Group Offset Behavior

**Scenario 1: Service Down < Kafka Retention Period (Typical)**

```
Timeline:
  10:00 - Event 1 arrives, processed successfully
  10:05 - Event 2 arrives, processed successfully
  10:10 - Kafka broker crashes
  10:20 - Kafka broker comes back up
  10:25 - Our service reconnects

Result:
  ✅ Service resumes from offset after Event 2
  ✅ No events are re-processed (offsets preserved in Kafka broker)
  ✅ No data loss
```

**Scenario 2: Service Down > Kafka Retention Period (Unlikely but Possible)**

```
Timeline:
  10:00 - Event 1 processed, offset committed to Kafka
  12:00 - Service crashes (still down)
  24:00 - Kafka retention expires (e.g., 7 days default)
  25:00 - Service comes back up

Result:
  ❌ Events older than retention are LOST (garbage collected by Kafka)
  ❌ Service resumes from earliest available offset
  ❌ Data loss for those ~24 hours of events
```

### Configuration & Mitigation

**Kafka Broker Configuration (Recommended):**

```json
{
  "KafkaLocationWorkflow": {
    "Kafka": {
      "BootstrapServers": "kafka:9092",
      "Topic": "device-events",
      "ConsumerGroupId": "location-ingestion-v1",
      "AutoOffsetReset": "earliest",
      "EnableAutoCommit": false,
      "SessionTimeoutMs": 30000,
      "HeartbeatIntervalMs": 10000
    }
  }
}
```

**Configuration Details:**

- **`AutoOffsetReset: "earliest"`**
  - If offsets are lost or invalid, start from the beginning of the topic
  - Alternative: `"latest"` (skip missed messages, may lose data)
  - Recommendation: Use `"earliest"` for data integrity
  - ⚠️ Only matters if consumer group crashes and Kafka broker also crashes (unlikely)

- **`EnableAutoCommit: false`**
  - ✅ CRITICAL: Disable auto-commit of offsets
  - Give us control over WHEN offsets are committed
  - See "Database Failure Recovery" section below for offset commit strategy

- **`SessionTimeoutMs: 30000`**
  - Kafka will wait 30 seconds before considering consumer dead
  - If service unresponsive for 30s, Kafka rebalances consumer group
  - Recommendation: 30 seconds is reasonable for most cases

- **`HeartbeatIntervalMs: 10000`**
  - Consumer sends heartbeat every 10 seconds to prove it's alive
  - Kafka tracks if heartbeats stop
  - Recommendation: Keep at 10 seconds

**Recommended Kafka Topic Retention (Server-Side):**

```bash
# Set topic retention to at least 7 days (recommended for daily operations)
kafka-configs.sh --bootstrap-server kafka:9092 \
  --entity-type topics \
  --entity-name device-events \
  --alter \
  --add-config retention.ms=604800000  # 7 days in milliseconds
```

**Rationale:**
- Service can be down up to 7 days without data loss
- Gives operations team time to recover and restart service
- Typical backup windows fit within 7 days
- Adjust based on your SLA and disk capacity

---

## Database Failure Recovery

### What Happens If Database Write Fails and Service Goes Down?

**Critical Issue:** Default Kafka offset commit behavior can lose events.

### The Problem Scenario

```
Timeline (WITHOUT Proper Offset Management):
  10:00 - Batch 1 (1000 events) received from Kafka
  10:01 - Batch 1 decoded successfully
  10:02 - Batch 1 INSTANTLY committed offset to Kafka (AUTO-COMMIT)
  10:03 - DB connection timeout during write attempt
  10:04 - Retry fails, batch queued for later
  10:05 - Service crashes unexpectedly
  10:06 - Service restarts
  
Result:
  ❌ Offsets show "we processed up to event 1000"
  ❌ Batch 1 is lost (not in DB, not in Kafka queue)
  ❌ Data loss of 1000 events
```

### Recommended Solution: Commit After Success

**Strategy: Only commit Kafka offset AFTER successful database write**

```csharp
// Workflow execution order:
// 1. Consume from Kafka (do NOT commit yet)
// 2. Decode events
// 3. Batch by location
// 4. Archive batch
// 5. Write batch to database
// 6. Only if step 5 succeeds: Commit Kafka offset
// 7. If step 5 fails: Do NOT commit, retry on next run
```

**Implementation Pattern:**

```csharp
public class SaveWithOffsetCommit : TransformManyProcessStepBaseAsync<CompressedEventLogBase, CompressedEventLogBase>
{
    private readonly IEventLogRepository _repo;
    private readonly IKafkaConsumer _kafkaConsumer;  // Injected
    private readonly IWatchdogEmailService _emailService;

    protected override async IAsyncEnumerable<CompressedEventLogBase> 
        Process(CompressedEventLogBase input, [EnumeratorCancellation] CancellationToken cancelToken = default)
    {
        try
        {
            // Step 1: Write to database
            var result = await _repo.Upsert(input);
            
            // Step 2: Only commit Kafka offsets if DB write succeeded
            await _kafkaConsumer.CommitOffsetAsync(input.BatchId, cancelToken);
            
            _logger.LogInformation("Batch {BatchId} saved and offset committed", input.Id);
            yield return result;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to save batch {BatchId}. Offsets NOT committed - will retry on restart", input.Id);
            
            // Alert operations team
            await _emailService.SendAlert(
                subject: $"❌ Database Write Failed (Batch will be retried): {input.Id}",
                body: $"Failed to write batch to database. Offsets are NOT committed.\n\n" +
                      $"On restart, this batch will be reprocessed from Kafka.\n\n" +
                      $"Error: {ex.Message}");
            
            throw; // Fail the batch, will retry on next service restart
        }
    }
}
```

### Failure Scenarios & Recovery

**Scenario 1: DB Write Fails, Service Stays Running**

```
Timeline:
  10:00 - Batch 1 arrives, offsets NOT committed
  10:01 - DB connection timeout
  10:02 - Alert sent to ops
  10:03 - Service still running, retrying Batch 1
  10:10 - DB comes back up
  10:11 - Retry succeeds, offsets committed
  
Result:
  ✅ Batch 1 written exactly once (idempotent upsert)
  ✅ No data loss
  ✅ Small latency increase (~10 minutes)
```

**Scenario 2: DB Write Fails, Service Crashes**

```
Timeline:
  10:00 - Batch 1 arrives, offsets NOT committed
  10:01 - DB connection timeout
  10:02 - Alert sent to ops
  10:03 - Service crashes (unhandled exception from retry logic)
  10:05 - Ops team restarts service manually
  10:06 - Service reconnects to Kafka at same offset (Batch 1 not yet committed)
  10:07 - Batch 1 reprocessed from Kafka
  10:08 - DB comes back up, write succeeds
  10:09 - Offsets committed
  
Result:
  ✅ Batch 1 written exactly once (idempotent upsert handles duplicate)
  ✅ No data loss
  ✅ Assumes DB restored before service restart
```

**Scenario 3: DB Write Succeeds But Crash Before Offset Commit**

```
Timeline:
  10:00 - Batch 1 arrives
  10:01 - DB write succeeds (batch in DB)
  10:02 - About to commit offset...
  10:03 - CRASH (before offset commit completes)
  10:04 - Service restarts
  10:05 - Kafka offset still shows "before Batch 1"
  10:06 - Batch 1 reprocessed from Kafka
  10:07 - DB upsert detects duplicate (idempotent)
  
Result:
  ✅ Batch 1 in DB (duplicate write prevented by database)
  ✅ No data loss
  ✅ Minor duplicate write overhead (should be negligible)
```

### Database Idempotency Requirement

**Critical for this to work:** Database inserts must be **idempotent** (safe to insert same batch twice).

**Implementation in IEventLogRepository.Upsert():**

```csharp
public class EventLogRepository : IEventLogRepository
{
    public async Task<CompressedEventLogBase> Upsert(CompressedEventLogBase eventLog)
    {
        // Use MERGE or INSERT...ON CONFLICT...UPDATE
        // Keyed by: (LocationIdentifier, EventTimestamp, DeviceId)
        
        // SQL Server: MERGE
        // MySQL: INSERT...ON DUPLICATE KEY UPDATE
        // PostgreSQL: INSERT...ON CONFLICT...DO UPDATE
        
        // Example (SQL Server):
        string sql = @"
            MERGE INTO CompressedEventLogs AS target
            USING (SELECT @LocationId, @EventTimestamp, @DeviceId) AS source
            ON target.LocationId = source.LocationId 
               AND target.EventTimestamp = source.EventTimestamp
               AND target.DeviceId = source.DeviceId
            WHEN MATCHED THEN
                UPDATE SET Data = @Data, UpdatedAt = GETUTCDATE()
            WHEN NOT MATCHED THEN
                INSERT (LocationId, EventTimestamp, DeviceId, Data, CreatedAt, UpdatedAt)
                VALUES (@LocationId, @EventTimestamp, @DeviceId, @Data, GETUTCDATE(), GETUTCDATE());
        ";
        
        // Execute merge
        await connection.ExecuteAsync(sql, eventLog);
        return eventLog;
    }
}
```

### Dead-Letter Queue for Permanent Failures

**For errors that can't be recovered** (schema mismatch, foreign key errors), use dead-letter queue:

```csharp
public class SaveWithDeadLetter : TransformManyProcessStepBaseAsync<CompressedEventLogBase, CompressedEventLogBase>
{
    private readonly IEventLogRepository _repo;
    private readonly IKafkaConsumer _kafkaConsumer;
    private readonly IKafkaProducer _deadLetterProducer;  // Dead-letter topic

    protected override async IAsyncEnumerable<CompressedEventLogBase> 
        Process(CompressedEventLogBase input, [EnumeratorCancellation] CancellationToken cancelToken = default)
    {
        try
        {
            await _repo.Upsert(input);
            await _kafkaConsumer.CommitOffsetAsync(input.BatchId, cancelToken);
            yield return input;
        }
        catch (ForeignKeyException ex)
        {
            // Permanent error - location doesn't exist
            _logger.LogError(ex, "Foreign key error for batch {BatchId}. Sending to dead-letter queue.", input.Id);
            
            // Send to dead-letter topic for manual inspection
            await _deadLetterProducer.ProduceAsync(
                "device-events-dead-letter",
                new { 
                    originalBatch = input,
                    error = ex.Message,
                    timestamp = DateTime.UtcNow,
                    reason = "Foreign key constraint violation"
                });
            
            // Commit offset so we don't retry forever
            await _kafkaConsumer.CommitOffsetAsync(input.BatchId, cancelToken);
            
            // Alert ops team for manual intervention
            await _emailService.SendAlert(
                subject: $"🔴 DEAD-LETTER: Foreign Key Error - Manual Inspection Required",
                body: $"Batch {input.Id} sent to dead-letter queue.\n\n" +
                      $"Error: {ex.Message}\n\n" +
                      $"Topic: device-events-dead-letter\n\n" +
                      $"Action: Verify location exists in reference database");
            
            throw;
        }
        catch (ConstraintViolationException ex)
        {
            // Could be duplicate (idempotent) or schema issue
            _logger.LogWarning(ex, "Constraint violation for batch {BatchId}. Checking if idempotent...", input.Id);
            
            // Check if batch already exists in DB
            var existingBatch = await _repo.GetByBatchIdAsync(input.BatchId);
            if (existingBatch != null)
            {
                _logger.LogInformation("Batch {BatchId} already in database. Committing offset (idempotent).", input.Id);
                await _kafkaConsumer.CommitOffsetAsync(input.BatchId, cancelToken);
                yield return existingBatch;
            }
            else
            {
                // Not idempotent - real constraint violation
                _logger.LogError(ex, "Real constraint violation for batch {BatchId}. Sending to dead-letter.", input.Id);
                
                await _deadLetterProducer.ProduceAsync("device-events-dead-letter", new
                {
                    originalBatch = input,
                    error = ex.Message,
                    timestamp = DateTime.UtcNow,
                    reason = "Non-idempotent constraint violation"
                });
                
                await _kafkaConsumer.CommitOffsetAsync(input.BatchId, cancelToken);
                throw;
            }
        }
    }
}
```

### Monitoring & Alerting for Recovery

**Key Metrics:**

- `Events_Committed_Offset_Lag` - How many events waiting for successful DB write
- `Batches_Pending_Offset_Commit` - Number of failed batches retrying
- `Dead_Letter_Queue_Size` - Count of permanent failures
- `Database_Write_Retry_Count` - Retries in progress

**Example Alert Escalation:**

```csharp
// Escalate alert if offset lag grows
if (offsetLag > 10000)  // 10K+ events not yet committed
{
    // Tier 1: Email ops team
    await SendAlert("High offset lag: " + offsetLag);
    
    // Tier 2: If lag grows for 5 minutes, escalate to on-call
    if (offsetLag > 100000 && lagGrowingFor > 5 * 60000)
    {
        await CallOnCall("CRITICAL: Kafka offset lag not decreasing. Check database status.");
    }
}
```

### Email Alert Template Examples

**Kafka Connection Lost:**
```
Subject: 🚨 ALERT: Kafka Connection Lost

Body:
Failed to connect to Kafka broker
Broker: kafka:9092
Topic: device-events
Timestamp: 2026-03-27 14:30:00 UTC

Action Required:
- Check Kafka broker status
- Verify network connectivity
- Review Kafka error logs

Service will attempt automatic reconnection every 30 seconds.
```

**Database Write Failure (3x):**
```
Subject: 🔴 CRITICAL: Database Write Failures (3x)

Body:
Location Event Ingestion workflow failed to write to database 3 times.

Error: Duplicate entry for primary key
Last Batch ID: batch-20260327-143025-loc-123
Affected Location: LOC-123

Events Queued: ~2,950 pending
Memory Usage: 542 MB

Action Required:
- Check database error logs
- Verify schema and constraints
- Manually inspect pending batches
- Restart service once fixed

Do not ignore - events will continue to queue in memory.
```

---

## Deployment & Operations

### Docker Deployment

**Dockerfile Example:**
```dockerfile
FROM mcr.microsoft.com/dotnet/aspnet:8.0-alpine

WORKDIR /app
COPY bin/Release/net8.0/publish/ .

# Health check
HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:80/health || exit 1

ENTRYPOINT ["dotnet", "ATSPM.Infrastructure.dll"]
```

**Docker Compose Example:**
```yaml
version: '3.8'

services:
  kafka-event-ingestion:
    image: atspm/kafka-location-ingestion:latest
    container_name: kafka-ingestion-service
    restart: always
    environment:
      - KafkaLocationWorkflow__Kafka__BootstrapServers=kafka:9092
      - KafkaLocationWorkflow__Batching__BatchSize=1000
      - KafkaLocationWorkflow__Batching__TimeoutSeconds=5
      - KafkaLocationWorkflow__EmailNotifications__AdminEmails=ops-team@example.com
    ports:
      - "8080:80"
    healthcheck:
      test: ["CMD", "curl", "-f", "http://localhost/health"]
      interval: 30s
      timeout: 10s
      retries: 3
    depends_on:
      - kafka
      - database
    networks:
      - atspm-network

  kafka:
    image: confluentinc/cp-kafka:7.2.1
    container_name: kafka
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://kafka:9092
    networks:
      - atspm-network

networks:
  atspm-network:
    driver: bridge
```

### Windows Service Deployment

```bash
# Create Windows Service wrapper for .NET application
# Use NSSM (Non-Sucking Service Manager)

nssm install AtspmKafkaIngestion "C:\Program Files\ATSPM\Infrastructure.exe"
nssm set AtspmKafkaIngestion AppDirectory "C:\Program Files\ATSPM"
nssm set AtspmKafkaIngestion AppRotateFiles 1
nssm set AtspmKafkaIngestion AppRotateOnline 1
nssm set AtspmKafkaIngestion AppRotateBytes 10485760
nssm start AtspmKafkaIngestion
```

### Kubernetes Deployment

**deployment.yaml Example:**
```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kafka-location-ingestion
  namespace: atspm
spec:
  replicas: 1  # DO NOT SCALE - only one consumer group instance per workflow
  strategy:
    type: RollingUpdate
    rollingUpdate:
      maxSurge: 0
      maxUnavailable: 1
  selector:
    matchLabels:
      app: kafka-location-ingestion
  template:
    metadata:
      labels:
        app: kafka-location-ingestion
    spec:
      containers:
      - name: kafka-ingestion
        image: atspm/kafka-location-ingestion:latest
        imagePullPolicy: Always
        ports:
        - containerPort: 80
        env:
        - name: KafkaLocationWorkflow__Kafka__BootstrapServers
          value: "kafka:9092"
        - name: KafkaLocationWorkflow__Batching__BatchSize
          value: "1000"
        livenessProbe:
          httpGet:
            path: /health
            port: 80
          initialDelaySeconds: 10
          periodSeconds: 30
          timeoutSeconds: 5
          failureThreshold: 3
        readinessProbe:
          httpGet:
            path: /health
            port: 80
          initialDelaySeconds: 5
          periodSeconds: 10
          timeoutSeconds: 5
          failureThreshold: 2
        resources:
          requests:
            memory: "256Mi"
            cpu: "250m"
          limits:
            memory: "1Gi"
            cpu: "1000m"
      restartPolicy: Always
```

### Health Checks & Monitoring

**Health Check Endpoint:**
```csharp
app.MapHealthChecks("/health", new HealthCheckOptions
{
    ResponseWriter = async (context, report) =>
    {
        context.Response.ContentType = "application/json";
        var response = new
        {
            status = report.Status.ToString(),
            timestamp = DateTime.UtcNow,
            checks = report.Entries.Select(e => new
            {
                name = e.Key,
                status = e.Value.Status.ToString(),
                description = e.Value.Description
            })
        };
        await context.Response.WriteAsJsonAsync(response);
    }
});
```

**Metrics to Monitor:**
- `KafkaLocationEventWorkflow_Events_Processed_Total` (counter)
- `KafkaLocationEventWorkflow_Batch_Size_Average` (gauge)
- `KafkaLocationEventWorkflow_Database_Write_Duration_Ms` (histogram)
- `KafkaLocationEventWorkflow_Kafka_Connection_Status` (gauge: 0=down, 1=up)
- `KafkaLocationEventWorkflow_Error_Count_Total` (counter per error type)

---

## Testing Strategy

### Unit Testing

- Memory-based Kafka consumer for testing
- Mock `IEventLogImporter` for decode testing
- Mock `IEventLogRepository` for database testing
- Verify batch logic with various LocationIdentifier counts
- Verify error handling and dead-letter queue routing

### Integration Testing

- Real Kafka test broker (Docker)
- Real database with test data
- End-to-end event flow validation
- Failure scenario simulation (Kafka disconnect, DB timeout)
- Load testing: 10K, 100K, 500K events/sec

### Performance Testing

- Measure latency (event arrival to DB write)
- Measure throughput (events/sec)
- Memory usage under load
- Database connection pool utilization
- CPU usage with various parallelism settings

### Pre-Production Validation

- Dry-run with production-like data volume
- Load testing at 150% expected peak load
- Kafka failure scenarios
- Database failover scenarios
- Email alert delivery verification

---

## Risks & Mitigation

| Risk | Impact | Likelihood | Mitigation |
|------|--------|-----------|-----------|
| **Kafka broker unavailable** | Events not ingested, latency increases | Medium | Persistent reconnection logic, health checks, alerts |
| **Kafka retention exceeded while service down** | Data loss of old events | Very Low | Set retention ≥ 7 days, SLA ≤ 7 days downtime, monitor lag |
| **Database write fails then service crashes** | Data loss if offsets committed early | Low | Commit offsets AFTER successful DB write (not auto-commit), idempotent upserts |
| **Database connection exhaustion** | Write failures, events queue in memory | Low | Connection pooling (10), single writer thread, monitoring |
| **Memory exhaustion** | Service crash, data loss | Low | Backpressure, batch timeout, memory monitoring |
| **Event decode failure** | Invalid data in system | Medium | Dead-letter queue, schema validation, error tracking |
| **Duplicate event write** | Data duplication | Low | Database upsert with idempotency key, prevent if offset commit succeeds |
| **Email alert fatigue** | Alerts ignored | Low | Intelligent thresholding, alert aggregation, escalation rules |
| **Kafka consumer lag grows unbounded** | Events progressively delayed | Low | Monitor lag, tune parallelism, check downstream bottlenecks |
| **Location identifier collisions** | Wrong locations grouped together | Very Low | Unique constraint on LocationIdentifier in batch grouping |

---

## Success Criteria

✅ **Implementation Complete When:**

1. ✅ Continuous consumption from Kafka (no message loss in normal operation)
2. ✅ Events processed at 100,000+ events/second in load testing
3. ✅ Latency from Kafka receipt to database write < 10 seconds (p99)
4. ✅ Graceful handling of Kafka/database failures with alerts
5. ✅ Service stays running for 7+ days without restart (stability)
6. ✅ Email alerts sent and received for critical failures
7. ✅ Memory usage remains stable (no memory leaks)
8. ✅ Batch grouping by LocationIdentifier verified in database
9. ✅ Event deduplication working (idempotent inserts)
10. ✅ Graceful shutdown completes pending operations within 60 seconds

---

## Core Project Requirements Checklist

| Requirement | Status | Notes |
|-------------|--------|-------|
| **1. Implement Kafka Listener** | ✅ Included | KafkaLocationEventHostedService + KafkaConsumer integration |
| **2. Modify TPL Insert** | ✅ Included | BatchByLocationId + SaveWithErrorNotification workflow steps |
| **3. Configure Fail-Safe Mechanisms** | ✅ Included | Offset commit strategy, dead-letter queues, idempotent DB writes, retry logic |
| **4. Perform Load Testing** | ✅ Included | Load testing strategy: 10K, 100K, 500K events/sec scenarios |
| **5. Develop Unit Tests** | ✅ Included | Unit testing + integration testing + performance testing scopes |

---

## Extra Features to Add If We Have Time

### Phase 5: Advanced Monitoring & Observability (Optional)

**Deliverables:**
- Application Insights / DataDog integration for metrics collection
- Custom health check indicators
- Real-time dashboard for Kafka lag, batch throughput, error rates
- Prometheus metrics endpoint for Kubernetes monitoring
- Historical trending and alerting on trends (e.g., avg batch size increasing)

**Estimated Effort:** 1-2 weeks

**Value:**
- Early warning on degradation
- Capacity planning insights
- Performance optimization data

---

### Phase 6: Advanced Database Optimization (Optional)

**Deliverables:**
- Connection pool tuning and dynamic adjustment
- Batch size auto-tuning based on DB response times
- Compressed event log storage optimization (compression ratio analysis)
- Database query optimization and index strategies
- Archive purging strategy for old compressed logs

**Estimated Effort:** 1-2 weeks

**Value:**
- 20-30% reduction in DB write latency
- Better resource utilization
- Cost savings on storage

---

### Phase 7: Consumer Group Management & Scaling (Optional)

**Deliverables:**
- Multiple consumer group instances for horizontal scaling
- Consumer group rebalancing strategy
- Partition assignment optimization
- Consumer lag monitoring and alerting
- Dead-letter queue consumer service (manual inspection & replay)

**Estimated Effort:** 2-3 weeks

**Value:**
- Scale to 500K+ events/sec if needed
- Better distribution of load
- Partition-level diagnostics

---

### Phase 8: Advanced Error Handling & Recovery (Optional)

**Deliverables:**
- Circuit breaker pattern for failing downstream services
- Exponential backoff with jitter for retries
- Bulkhead isolation (separate threads for different error types)
- Automatic recovery procedures (e.g., auto-restart Kafka consumer on repeated failures)
- Human-in-the-loop recovery for dead-letter queue processing
- Event replay capability (replay events from specific timestamp)

**Estimated Effort:** 2-3 weeks

**Value:**
- More resilient to cascading failures
- Better recovery from edge cases
- Manual override capabilities for operations team

---

### Phase 9: Performance & Tuning Tools (Optional)

**Deliverables:**
- Performance profiling guide (CPU, memory, I/O)
- Load testing harness (generate synthetic events at configurable rates)
- Batch size recommendation engine (based on Kafka lag and DB throughput)
- Parallelism tuning analyzer
- Bottleneck identification tool

**Estimated Effort:** 1-2 weeks

**Value:**
- Easy performance baseline establishment
- Tuning recommendations for different deployment sizes
- Self-service performance diagnostics

---

### Phase 10: Operational Runbooks & Documentation (Optional)

**Deliverables:**
- Runbook: Kafka connection troubleshooting
- Runbook: Database write failures (recovery procedures)
- Runbook: Memory leak detection and remediation
- Runbook: Consumer group rebalancing
- Runbook: Dead-letter queue processing and event replay
- FAQ: Common issues and solutions
- Performance tuning guide by deployment size
- Disaster recovery procedures

**Estimated Effort:** 1 week

**Value:**
- Faster MTTR (mean time to recovery) for operations
- Self-service troubleshooting
- Knowledge capture for team

---

### Phase 11: Advanced Testing Scenarios (Optional)

**Deliverables:**
- Chaos engineering tests (random service failures)
- Extended stability testing (30 days continuous running)
- Multi-region failover testing
- Kafka broker failure/recovery scenarios
- Database failover testing
- Network partition testing
- Memory pressure testing
- Concurrent offset commit testing

**Estimated Effort:** 2-3 weeks

**Value:**
- High confidence in production readiness
- Edge case handling
- SLA validation

---

### Phase 12: Integration with Existing Systems (Optional)

**Deliverables:**
- Integration with existing WatchDog service for unified alerting
- Integration with existing health check framework
- Metrics pipeline to existing monitoring system
- Log aggregation setup
- Integration tests with real production-like data

**Estimated Effort:** 1-2 weeks

**Value:**
- Unified operations experience
- Reuse of existing infrastructure
- Lower operational overhead

---

### Phase 13: API & Management Interface (Optional)

**Deliverables:**
- REST API for workflow control (pause, resume, restart)
- Consumer group offset reset endpoint (emergency rewind)
- Metrics query endpoint (real-time status)
- Batch replay endpoint (replay events by date range)
- Configuration hot-reload (change settings without restart)
- Admin dashboard web UI (real-time visualization)

**Estimated Effort:** 2-3 weeks

**Value:**
- Operational flexibility
- Emergency recovery procedures
- Real-time visibility

---

## Recommended Prioritization

**Must Have (Core Commitment):**
- Core Kafka listener implementation
- TPL Dataflow pipeline with batching
- Fail-safe mechanisms (offset management, dead-letter)
- Unit & integration tests
- Load testing validation

**Should Have (Add if timeline allows ~3-4 weeks extra):**
- Advanced monitoring & observability (Phase 5)
- Operational runbooks & documentation (Phase 10)
- Integration with existing systems (Phase 12)

**Nice to Have (Add if budget allows ~8+ weeks extra):**
- All remaining phases

---

## Timeline Estimate (Extended)

| Phase | Duration | Priority | Status |
|-------|----------|----------|--------|
| Design & Approval | 1-2 weeks | Must | **Awaiting Approval** |
| **Core Implementation** | **2-3 weeks** | **Must** | Blocked on approval |
| **Error Handling & Tests** | **1-2 weeks** | **Must** | Blocked on approval |
| **Load Testing & Tuning** | **1 week** | **Must** | Blocked on approval |
| **Documentation** | **3-5 days** | Must | Blocked on approval |
| **Total Core** | **~8 weeks** | - | - |
| Phase 5: Monitoring | 1-2 weeks | Should | Optional |
| Phase 6: DB Optimization | 1-2 weeks | Should | Optional |
| Phase 7: Consumer Scaling | 2-3 weeks | Should | Optional |
| Phase 8: Advanced Error Handling | 2-3 weeks | Nice | Optional |
| Phase 9: Performance Tools | 1-2 weeks | Nice | Optional |
| Phase 10: Runbooks | 1 week | Should | Optional |
| Phase 11: Chaos Testing | 2-3 weeks | Nice | Optional |
| Phase 12: System Integration | 1-2 weeks | Nice | Optional |
| Phase 13: Management API | 2-3 weeks | Nice | Optional |
| **Total Extended** | **~30+ weeks** | - | - |

---

## ⚡ COMPRESSED 2-WEEK SPRINT PLAN (Contract Timeline)

### ⚠️ Important: Scope Reduction Required

**Constraint:** 2 weeks to deliver all 5 core requirements  
**Current Estimate:** ~8 weeks for full implementation  
**Compression Ratio:** 4x faster (very aggressive)

**Approach:** MVP feature set with deferred enhancements

### MVP Scope (Must Deliver in 2 Weeks)

✅ **Implement Kafka Listener** (Minimal viable version)
- Basic consumer connecting to Kafka topic
- Simple event consumption loop
- No advanced consumer group management

✅ **Modify TPL Insert** (Basic batching only)
- BatchBlock for event collection
- Simple batch-by-location logic
- No advanced partition strategies

✅ **Configure Fail-Safe Mechanisms** (Essential only)
- Offset commit after DB write (no auto-commit)
- Basic dead-letter queue for errors
- Email alerts on critical failures (Kafka down, DB down)

✅ **Perform Load Testing** (Smoke test level)
- Basic load testing script (10K events)
- Measure throughput and latency
- No 100K/500K comprehensive testing

✅ **Develop Unit Tests** (Core path only)
- Unit tests for decode and batch logic
- Integration test for happy path
- No chaos/edge case testing

### Deferred Features (Post-Contract)

❌ **Not in 2 weeks (add after delivery):**
- Advanced monitoring/metrics
- Performance optimization
- Consumer group scaling
- Extended chaos testing
- Advanced failure scenarios
- Management API
- Detailed documentation

---

### Week 1: Implementation Sprint

#### **Day 1-2: Kafka Listener Setup (8 hours)**

**Tasks:**
- [ ] Create `KafkaEvent.cs` model (30 min)
- [ ] Create `KafkaLocationWorkflowOptions.cs` config class (30 min)
- [ ] Create basic Kafka consumer wrapper (2 hours)
- [ ] Implement `KafkaLocationEventHostedService` (3 hours)
- [ ] Wire into Program.cs DI (1 hour)

**Deliverable:** Service starts, connects to Kafka, logs messages

**Shortcut:** Use Confluent.Kafka library only (no abstraction layer)

---

#### **Day 3-4: TPL Workflow & Batching (8 hours)**

**Tasks:**
- [ ] Create `KafkaLocationEventWorkflow` class (2 hours)
- [ ] Create `DecodeKafkaEventsWithErrorTracking` step (2 hours)
- [ ] Create `BatchByLocationId` step with TimeoutBlock (2 hours)
- [ ] Reuse existing `ArchiveDataEvents` (30 min)
- [ ] Link workflow steps together (1 hour)

**Deliverable:** Events flow through decode → batch → archive pipeline

**Shortcut:** Keep decode simple (thin wrapper around existing importer)

---

#### **Day 5: Offset Management & Error Handling (8 hours)**

**Tasks:**
- [ ] Create `SaveWithErrorNotification` wrapping existing save step (2 hours)
- [ ] Implement offset commit AFTER DB write (1.5 hours)
- [ ] Create basic dead-letter handler (1.5 hours)
- [ ] Configure appsettings.json with Kafka settings (1 hour)
- [ ] Add email alert on Kafka disconnect (1 hour)
- [ ] Testing above components (1 hour)

**Deliverable:** Offsets committed correctly, errors sent to dead-letter

**Shortcut:** Dead-letter = simple file logging (upgrade to Kafka topic later)

---

### Week 2: Testing & Validation Sprint

#### **Day 6-7: Unit Tests (8 hours)**

**Tasks:**
- [ ] Unit test: `DecodeKafkaEventsWithErrorTracking` (2 hours)
- [ ] Unit test: `BatchByLocationId` logic (2 hours)
- [ ] Unit test: Offset commit on success/failure (2 hours)
- [ ] Integration test: Full happy path (1.5 hours)
- [ ] Integration test: Error scenarios (0.5 hours)

**Deliverable:** ≥80% code coverage on critical paths

**Shortcut:** Mock Kafka consumer, mock DB

**Test Framework:** MSTest or xUnit (already in project)

---

#### **Day 8-9: Load Testing (8 hours)**

**Tasks:**
- [ ] Create load test script (Kafka event generator) (2 hours)
- [ ] Run baseline test: 1000 events/sec (1 hour)
- [ ] Run stress test: 10,000 events/sec (1 hour)
- [ ] Measure latency, throughput, memory (1 hour)
- [ ] Document results and create report (2 hours)

**Deliverable:** Load test results showing throughput and latency baseline

**Shortcut:** Simple console app to generate events (not comprehensive)

**Target:** Show ≥10K events/sec sustained

---

#### **Day 10: Deployment & Validation (4 hours)**

**Tasks:**
- [ ] Create Docker Compose for local testing (1.5 hours)
- [ ] Manual end-to-end validation (1 hour)
- [ ] Bug fixes and final tweaks (1.5 hours)

**Deliverable:** Working Docker Compose setup, all tests passing

---

### Daily Standup Goals (Template)

```
Day X Status:
- ✅ Completed: [Task 1, Task 2]
- ⏳ In Progress: [Task]
- 🚫 Blocked: [Issue]
- 📊 Risk Level: Green/Yellow/Red
```

---

### Risk Mitigation for 2-Week Timeline

| Risk | Likelihood | Mitigation |
|------|-----------|-----------|
| **Scope creep** | HIGH | Red-line MVP; defer extras to Phase 2 |
| **Testing incomplete** | MEDIUM | Focus on happy path only in Week 2 |
| **Kafka connection issues** | MEDIUM | Start with Docker Kafka early, test in parallel |
| **DB schema incompatibility** | MEDIUM | Validate idempotent upsert works on Day 1 |
| **Load test reveals bottleneck** | MEDIUM | Cap test at 10K events/sec (not ambitious) |
| **Team context switching** | HIGH | Dedicated sprint, no interruptions |
| **Offset commit bugs** | MEDIUM | Heavy testing on Day 5-6 |

---

### Definition of Done (2 Weeks)

✅ **Requirement 1: Kafka Listener**
- [ ] Connects to Kafka on startup
- [ ] Consumes messages continuously
- [ ] Logs connection status

✅ **Requirement 2: TPL Insert**
- [ ] Decode → Batch → Archive → Save pipeline works
- [ ] Events batched by LocationIdentifier
- [ ] No data loss in happy path

✅ **Requirement 3: Fail-Safe Mechanisms**
- [ ] Offsets committed AFTER successful DB write
- [ ] Dead-letter queue captures errors
- [ ] Email alerts on Kafka/DB failures

✅ **Requirement 4: Load Testing**
- [ ] Load test script creates and measures throughput
- [ ] Achieves ≥10K events/sec
- [ ] Latency < 5 seconds documented

✅ **Requirement 5: Unit Tests**
- [ ] ≥80% code coverage on workflow steps
- [ ] Happy path integration test passes
- [ ] Error handling tested

---

### What's NOT in 2 Weeks (Post-Delivery Backlog)

| Feature | Why Deferred | Effort |
|---------|-------------|--------|
| **Consumer group scaling** | Complex partition management | 2-3 weeks |
| **Advanced monitoring (Prometheus)** | Nice-to-have, not required | 1-2 weeks |
| **Chaos testing** | Beyond MVP scope | 2-3 weeks |
| **100K+ events/sec testing** | Stress testing, not baseline | 1 week |
| **Operational runbooks** | Required for production roll-out | 1 week |
| **Management API** | Admin features for future | 2-3 weeks |
| **System integration (WatchDog)** | Can integrate after MVP | 1-2 weeks |

---

### Sprint Success Criteria

🎯 **On Day 10, you should have:**

1. 🟢 Working Kafka listener consuming events
2. 🟢 Events processed through batching → saving pipeline
3. 🟢 Offset management working correctly
4. 🟢 Email alerts firing on failures
5. 🟢 Unit tests passing (≥80% coverage)
6. 🟢 Load test showing 10K events/sec capability
7. 🟢 Docker Compose environment running end-to-end
8. 🟢 All 5 requirements met at MVP level

---

### Recommended Team Composition

- **1 Senior Dev:** Architecture, Kafka integration, mentoring
- **1-2 Mid/Junior Devs:** Implementation, testing
- **1 QA/Test:** Load testing, test automation
- **1 DevOps:** Docker setup, environment configuration

**Full-time sprint:** No context switching, dedicated team

---

### Communication & Handoff

**Week 1 Checkpoint (Day 5):**
- [ ] Kafka listener working
- [ ] Workflow pipeline linked
- [ ] Offset management tested

**Week 2 Final (Day 10):**
- [ ] All tests passing
- [ ] Load testing complete
- [ ] Ready for contract sign-off

**Post-Sprint (Week 3+):**
- Document known limitations
- Plan Phase 2: Advanced features
- Schedule production deployment

---

### Notes & Dependencies

**Critical Assumptions for 2-Week Timeline:**
1. ✅ Database idempotent upsert already works (validate Day 1)
2. ✅ Kafka broker accessible and configured
3. ✅ Team has Kafka/C# experience
4. ✅ No external approvals/change control delays
5. ✅ Test environment available Day 1

**If any assumption fails:** Timeline extends to 3-4 weeks

---

## Approval Sign-Off

| Role | Name | Date | Signature |
|------|------|------|-----------|
| **Technical Lead** | _______________ | _______ | ___________ |
| **Architecture** | _______________ | _______ | ___________ |
| **Operations** | _______________ | _______ | ___________ |
| **Product/Business** | _______________ | _______ | ___________ |

---

## Document History

| Version | Date | Author | Changes |
|---------|------|--------|---------|
| 1.0 | 2026-03-27 | Design Team | Initial design document |

---

**END OF DOCUMENT**
