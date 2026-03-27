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
   - Configurable batch size (e.g., 1000 events per location)
   - Configurable batch timeout (e.g., 5 seconds max wait)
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
│   "deviceId": "DEVICE-001",                                     │
│   "locationIdentifier": "LOC-123",                              │
│   "eventTimestamp": "2026-03-27T14:30:00Z",                     │
│   "eventData": "...",                                           │
│   "payload": {...}                                              │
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
        ┌──────────────────────────────┐
        │ KafkaLocationEventHostedService       │
        │ starts as BackgroundService   │
        └──────────────────┬─────────────┘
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
              └────────────────────┬──────────┘
                                   │
                    ┌──────────────┴──────────────┐
                    │                             │
                    ▼                             ▼
        ┌────────────────────┐      ┌────────────────────────┐
        │ Events flow in     │      │ Graceful Shutdown      │
        │ continuously       │      │ (App stops)            │
        │ 24/7               │      │ Workflow completes     │
        │                    │      │ pending events         │
        │ (repeat forever)   │◄─────┤ then closes           │
        └────────────────────┘      └────────────────────────┘
```

---

## Architecture Diagram

### Component Relationships

```
┌─────────────────────────────────────────────────────────────────┐
│                    ASP.NET Core Application                      │
│                                                                  │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │ Hosted Services / Background Tasks                       │   │
│  │                                                           │   │
│  │  ┌────────────────────────────────────────────────────┐  │   │
│  │  │ KafkaLocationEventHostedService                   │  │   │
│  │  │ - Starts on app startup                           │  │   │
│  │  │ - Manages workflow lifecycle                      │  │   │
│  │  │ - Handles graceful shutdown                       │  │   │
│  │  └───────────┬────────────────────────────────────────┘  │   │
│  │             │                                            │   │
│  │             ▼                                            │   │
│  │  ┌────────────────────────────────────────────────────┐  │   │
│  │  │ KafkaLocationEventWorkflow                        │  │   │
│  │  │ - Input: ActionBlock<KafkaEvent>                 │  │   │
│  │  │ - Steps: Decode → Batch → Archive → Save        │  │   │
│  │  │ - Output: ChannelWriter<CompressedEventLogBase>  │  │   │
│  │  └────────────────────────────────────────────────────┘  │   │
│  │                                                           │   │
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

4. **Kafka Availability**
   - Kafka cluster is stable and available 99.9% of the time during operation
   - Kafka broker configuration supports consumer groups and offset tracking
   - Topic retention is configured to prevent message loss before consumption
   - Kafka is accessible on configured bootstrap servers with authentication (if needed)

5. **Database Capacity**
   - Database connection pool (size 10) can sustain bulk inserts at scale
   - Database can handle 10-20 bulk insert operations per second
   - Existing `IEventLogRepository.Upsert()` is optimized for bulk operations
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
│   └── SaveWithErrorNotification.cs (NEW)
│       - Wraps existing SaveArchivedEventLogs
│       - Tracks consecutive failures
│       - Email alerts on DB failures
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
      "SessionTimeoutMs": 30000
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
| **Database connection exhaustion** | Write failures, events queue in memory | Low | Connection pooling (10), single writer thread, monitoring |
| **Memory exhaustion** | Service crash, data loss | Low | Backpressure, batch timeout, memory monitoring |
| **Event decode failure** | Invalid data in system | Medium | Dead-letter queue, schema validation, error tracking |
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

## Timeline Estimate

| Phase | Duration | Status |
|-------|----------|--------|
| Design & Approval | 1-2 weeks | **Awaiting Approval** |
| Core Implementation | 2-3 weeks | Blocked on approval |
| Error Handling & Tests | 1-2 weeks | Blocked on approval |
| Load Testing & Tuning | 1 week | Blocked on approval |
| Documentation | 3-5 days | Blocked on approval |
| **Total** | **~8 weeks** | |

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
