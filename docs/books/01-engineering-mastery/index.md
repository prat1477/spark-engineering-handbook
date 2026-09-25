---
title: "Book 1 — Spark Engineering Mastery"
description: Complete table of contents for the canonical, comprehensive Spark engineering book.
status: draft
audience: practitioner
tags: [book, mastery, toc, curriculum]
owner: "@spark-handbook/maintainers"
created: 2026-07-09
updated: 2026-09-25
---

# Book 1 — Spark Engineering Mastery

The canonical, comprehensive book. Every deep conceptual and hands-on Spark
topic has its **single home** here; the other three books reference these
chapters rather than duplicating them.

- **Role:** source of truth for concepts and engineering technique.
- **Chapter numbering:** continuous (`1…31`), grouped into Parts.
- **Section numbering:** `chapter.section` (e.g. `5.2`).
- **Prerequisites** are listed per chapter as internal dependencies.

## Modules

Content is authored and delivered as **modules of lessons**, which map onto the
conceptual chapter map below (see
[ADR-0003](../../adr/0003-module-lesson-content-model.md)).

| Module | Lessons | Covers |
| --- | --- | --- |
| [Module 1 — Spark Architecture and Execution Fundamentals](module-01-spark-architecture/index.md) | 12 | Parts I–II (plus intro to APIs, Spark UI, partitions) |
| [Module 2 — Spark APIs and Query Execution Internals](module-02-apis-and-execution-internals/index.md) | 6 | Ch 5–9, 19–20, 22–24 (APIs, execution, memory, diagnosis, shuffle, joins, AQE, resource tuning, EXPLAIN) |

_Further modules are added here as they are authored._

## Chapter map

The Parts and Chapters below are the conceptual syllabus. Lessons in the modules
above map onto these chapters.

---

## Part I — Foundations

### Chapter 1: Introduction to Apache Spark

_Prerequisites: none._

- 1.1 What Apache Spark Is and Is Not
- 1.2 A Short History and the Spark Ecosystem
- 1.3 Spark Compared to Other Engines
- 1.4 When (and When Not) to Use Spark
- 1.5 Anatomy of a Spark Application

### Chapter 2: Setting Up the Spark Environment

_Prerequisites: Chapter 1._

- 2.1 Installation and Runtime Modes
- 2.2 The Spark Shell, `spark-submit`, and PySpark
- 2.3 Notebooks and IDE Integration
- 2.4 Configuration Basics
- 2.5 Your First Spark Application

### Chapter 3: Core Concepts and Mental Models

_Prerequisites: Chapter 1._

- 3.1 A Distributed Computing Primer
- 3.2 Lazy Evaluation
- 3.3 Transformations vs. Actions
- 3.4 Immutability and Lineage
- 3.5 Narrow vs. Wide Dependencies

---

## Part II — Architecture and Internals

### Chapter 4: Cluster Architecture

_Prerequisites: Chapter 3._

- 4.1 Driver, Executors, and the Cluster Manager
- 4.2 Deploy Modes (Client vs. Cluster)
- 4.3 Cluster Manager Landscape (Standalone, YARN, Kubernetes)
- 4.4 Application, Job, and Session Lifecycles

### Chapter 5: The Execution Model

_Prerequisites: Chapter 4._

- 5.1 Jobs, Stages, and Tasks
- 5.2 The DAG Scheduler
- 5.3 The Task Scheduler
- 5.4 Shuffle Boundaries
- 5.5 Reading the Execution Timeline

### Chapter 6: Memory Management

_Prerequisites: Chapter 5._

- 6.1 The Unified Memory Model
- 6.2 Execution vs. Storage Memory
- 6.3 On-Heap and Off-Heap Memory
- 6.4 Garbage Collection Considerations

### Chapter 7: The Catalyst Optimizer and Tungsten

_Prerequisites: Chapter 5._

- 7.1 Logical and Physical Plans
- 7.2 Rule-Based Optimization
- 7.3 Cost-Based Optimization
- 7.4 Tungsten: Code Generation and Memory
- 7.5 Adaptive Query Execution (AQE)

---

## Part III — Core APIs

### Chapter 8: Resilient Distributed Datasets (RDDs)

_Prerequisites: Chapter 3._

- 8.1 Creating RDDs
- 8.2 Transformations and Actions
- 8.3 Pair RDDs and Key-Based Operations
- 8.4 Persistence and Partitioning
- 8.5 When RDDs Still Matter

### Chapter 9: DataFrames and Datasets

_Prerequisites: Chapter 8._

- 9.1 The DataFrame API
- 9.2 The Dataset API and Encoders
- 9.3 Schemas and Data Types
- 9.4 Columns, Expressions, and Functions
- 9.5 Interoperating with RDDs

### Chapter 10: Spark SQL

_Prerequisites: Chapter 9._

- 10.1 The SQL Interface
- 10.2 The Catalog, Databases, and Views
- 10.3 User-Defined Functions (UDFs and UDAFs)
- 10.4 Hive and External Catalog Integration

### Chapter 11: Data Sources and Sinks

_Prerequisites: Chapter 9._

- 11.1 Built-In File Formats (Parquet, ORC, Avro, JSON, CSV)
- 11.2 Partition Discovery and Pruning
- 11.3 JDBC and External Databases
- 11.4 The Data Source V2 API
- 11.5 Read and Write Patterns

---

## Part IV — Data Engineering

### Chapter 12: Data Transformation Patterns

_Prerequisites: Chapter 9, Chapter 10._

- 12.1 Joins
- 12.2 Aggregations and Grouping
- 12.3 Window Functions
- 12.4 Pivoting and Reshaping
- 12.5 Working with Nested and Complex Types

### Chapter 13: Data Quality and Schema Management

_Prerequisites: Chapter 11._

- 13.1 Schema Enforcement and Evolution
- 13.2 Null and Missing Value Handling
- 13.3 Deduplication Strategies
- 13.4 Validation and Constraints

### Chapter 14: File Formats and Storage

_Prerequisites: Chapter 11._

- 14.1 Row vs. Columnar Formats
- 14.2 Compression and Encoding
- 14.3 On-Disk Partitioning and Bucketing
- 14.4 Small Files and Compaction

### Chapter 15: Lakehouse Table Formats

_Prerequisites: Chapter 14._

- 15.1 The Lakehouse Model
- 15.2 Delta Lake
- 15.3 Apache Iceberg
- 15.4 Apache Hudi
- 15.5 ACID, Time Travel, and Schema Evolution

---

## Part V — Streaming

### Chapter 16: Structured Streaming Fundamentals

_Prerequisites: Chapter 9._

- 16.1 The Micro-Batch Model
- 16.2 Streaming Sources and Sinks
- 16.3 Triggers and Output Modes
- 16.4 The Streaming Query Lifecycle

### Chapter 17: Stateful Stream Processing

_Prerequisites: Chapter 16._

- 17.1 Event Time and Windowing
- 17.2 Watermarks and Late Data
- 17.3 State Stores and Management
- 17.4 Stream-Stream and Stream-Static Joins

### Chapter 18: Production Streaming Patterns

_Prerequisites: Chapter 17._

- 18.1 Checkpointing and Recovery
- 18.2 Exactly-Once Semantics
- 18.3 Kafka Integration
- 18.4 Continuous Processing

---

## Part VI — Performance Engineering

### Chapter 19: Measuring and Diagnosing Performance

_Prerequisites: Chapter 5, Chapter 7._

- 19.1 The Spark UI in Depth
- 19.2 Metrics and Instrumentation
- 19.3 Reading and Interpreting Query Plans
- 19.4 Benchmarking Methodology

### Chapter 20: Partitioning and Shuffle

_Prerequisites: Chapter 19._

- 20.1 Partition Sizing and Count
- 20.2 `repartition` vs. `coalesce`
- 20.3 The Shuffle Mechanism
- 20.4 Shuffle Tuning

### Chapter 21: Join Optimization

_Prerequisites: Chapter 20._

- 21.1 Join Strategies (Broadcast, Sort-Merge, Shuffle-Hash)
- 21.2 Broadcast Thresholds and Hints
- 21.3 Skewed Join Handling
- 21.4 AQE-Driven Join Tuning

### Chapter 22: Caching and Persistence

_Prerequisites: Chapter 6._

- 22.1 Storage Levels
- 22.2 When and What to Cache
- 22.3 Checkpointing for Truncating Lineage
- 22.4 Cache Eviction and Pitfalls

### Chapter 23: Resource and Configuration Tuning

_Prerequisites: Chapter 4, Chapter 6._

- 23.1 Executor, Core, and Memory Sizing
- 23.2 Dynamic Allocation
- 23.3 Parallelism and Default Partitions
- 23.4 The Configuration Reference

### Chapter 24: Data Skew and Spill Management

_Prerequisites: Chapter 20, Chapter 21._

- 24.1 Detecting Skew
- 24.2 Salting and Repartitioning
- 24.3 Spill to Disk
- 24.4 Handling Exploding Joins and Aggregations

---

## Part VII — Advanced Engineering

### Chapter 25: Extending Spark

_Prerequisites: Chapter 7, Chapter 11._

- 25.1 Custom Data Sources
- 25.2 Custom Catalyst Rules and Strategies
- 25.3 SparkListeners and the Plugin API

### Chapter 26: Machine Learning with MLlib

_Prerequisites: Chapter 9._

- 26.1 The Pipelines API
- 26.2 Feature Engineering
- 26.3 Training and Evaluation
- 26.4 Model Persistence and Serving

### Chapter 27: Graph Analytics

_Prerequisites: Chapter 8._

- 27.1 GraphX Fundamentals
- 27.2 GraphFrames
- 27.3 Common Graph Algorithms

### Chapter 28: PySpark Internals and Optimization

_Prerequisites: Chapter 9._

- 28.1 The Py4J Bridge and Execution Model
- 28.2 Pandas UDFs and Apache Arrow
- 28.3 Python Performance Considerations

### Chapter 29: Testing and Reliability of Spark Code

_Prerequisites: Chapter 9, Chapter 10._

- 29.1 Unit Testing Transformations
- 29.2 Integration and End-to-End Testing
- 29.3 Data Quality and Contract Testing
- 29.4 Local and CI Test Harnesses

---

## Part VIII — Running Spark

### Chapter 30: Deployment Foundations

_Prerequisites: Chapter 4._

- 30.1 Submitting Applications
- 30.2 Running on YARN
- 30.3 Running on Kubernetes
- 30.4 Managed Platforms Overview

### Chapter 31: Security Foundations

_Prerequisites: Chapter 30._

- 31.1 Authentication and Authorization Concepts
- 31.2 Encryption in Transit and at Rest
- 31.3 Secrets and Credential Handling

> Operational depth (deploying, hardening, and operating these in production)
> lives in [Book 3 — Production Playbook](../03-production-playbook/index.md).

---

## Learning path

Parts are designed to be read in order. The critical dependency spine is:

```mermaid
flowchart LR
  P1[Part I<br/>Foundations] --> P2[Part II<br/>Architecture]
  P2 --> P3[Part III<br/>Core APIs]
  P3 --> P4[Part IV<br/>Data Engineering]
  P3 --> P5[Part V<br/>Streaming]
  P2 --> P6[Part VI<br/>Performance]
  P3 --> P6
  P3 --> P7[Part VII<br/>Advanced]
  P2 --> P8[Part VIII<br/>Running Spark]
```

- Parts IV and V both build on Part III and can be read in either order.
- Part VI (Performance) needs both Part II (internals) and Part III (APIs).
- Part VIII pairs with [Book 3](../03-production-playbook/index.md) for
  production depth.
