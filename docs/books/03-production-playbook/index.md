---
title: "Book 3 — Spark Production Playbook"
description: Complete table of contents for the operational, runbook-style Spark production book.
status: scaffold
audience: operator
tags: [book, playbook, operations, toc]
owner: "@spark-handbook/maintainers"
created: 2026-07-09
updated: 2026-07-09
---

# Book 3 — Spark Production Playbook

The canonical home for **operational** knowledge: deploying, observing, securing,
and running Spark reliably. It owns procedures and runbooks; it references
[Book 1 — Engineering Mastery](../01-engineering-mastery/index.md) for the
underlying concepts rather than re-explaining them.

- **Role:** source of truth for operations and production practice.
- **Chapter numbering:** continuous (`1…25`), grouped into Parts.
- **Cross-book dependency:** assumes Book 1 Parts I–VI.
- Placeholders only.

---

## Part I — Production Foundations

### Chapter 1: Designing Spark for Production

_Prerequisites: Book 1 Part II (Architecture)._

- 1.1 Production Architecture Patterns
- 1.2 Environments and Isolation
- 1.3 Reliability and Availability Goals
- 1.4 Readiness Checklists

### Chapter 2: Capacity Planning and Sizing

_Prerequisites: Book 1 Chapter 23._

- 2.1 Workload Characterization
- 2.2 Cluster and Executor Sizing
- 2.3 Storage and Throughput Planning
- 2.4 Headroom and Growth

### Chapter 3: Configuration and Environment Management

_Prerequisites: Chapter 1._

- 3.1 Managing Spark Configurations at Scale
- 3.2 Environment Promotion (Dev, Staging, Prod)
- 3.3 Dependency and Artifact Management
- 3.4 Configuration as Code

---

## Part II — Deployment and Delivery

### Chapter 4: Running on YARN

_Prerequisites: Book 1 Chapter 30._

- 4.1 YARN Deployment Topology
- 4.2 Queues and Resource Management
- 4.3 Tuning YARN for Spark

### Chapter 5: Running on Kubernetes

_Prerequisites: Book 1 Chapter 30._

- 5.1 The Spark-on-Kubernetes Model
- 5.2 The Spark Operator
- 5.3 Storage, Networking, and Shuffle on K8s
- 5.4 Autoscaling on Kubernetes

### Chapter 6: Managed Platforms

_Prerequisites: Chapter 4, Chapter 5._

- 6.1 Databricks
- 6.2 Amazon EMR
- 6.3 Google Cloud Dataproc
- 6.4 Trade-offs and Portability

### Chapter 7: CI/CD and Release Management

_Prerequisites: Chapter 3._

- 7.1 Building and Packaging Spark Jobs
- 7.2 Automated Testing Gates
- 7.3 Deployment Pipelines
- 7.4 Versioning and Rollback

---

## Part III — Observability

### Chapter 8: Metrics and Monitoring

_Prerequisites: Book 1 Chapter 19._

- 8.1 The Spark Metrics System
- 8.2 Exporting to Prometheus and Friends
- 8.3 Key Metrics to Watch
- 8.4 Dashboards

### Chapter 9: Logging and Diagnostics

_Prerequisites: Chapter 8._

- 9.1 Log Configuration and Aggregation
- 9.2 Driver and Executor Logs
- 9.3 Structured and Correlated Logging

### Chapter 10: Spark UI and History Server in Production

_Prerequisites: Book 1 Chapter 19._

- 10.1 Deploying the History Server
- 10.2 Event Log Management
- 10.3 Post-Mortem Analysis Workflows

### Chapter 11: Alerting, SLOs, and Dashboards

_Prerequisites: Chapter 8._

- 11.1 Defining SLOs for Spark Workloads
- 11.2 Alerting Strategy
- 11.3 On-Call Dashboards

---

## Part IV — Reliability and Operations

### Chapter 12: Failure Modes and Recovery

_Prerequisites: Book 1 Part II._

- 12.1 Driver and Executor Failures
- 12.2 Task and Stage Retries
- 12.3 Straggler and Speculative Execution
- 12.4 Recovery and Restart Strategies

### Chapter 13: Orchestration and Scheduling

_Prerequisites: Chapter 7._

- 13.1 Orchestrators (Airflow, Dagster, and Others)
- 13.2 Dependencies and Backfills
- 13.3 Idempotency and Retries
- 13.4 Job SLAs

### Chapter 14: Operating Streaming Workloads

_Prerequisites: Book 1 Part V._

- 14.1 Monitoring Lag and Throughput
- 14.2 Scaling and Restarting Streams
- 14.3 State Store Operations
- 14.4 Upgrades Without Data Loss

### Chapter 15: Incident Response and Runbooks

_Prerequisites: Chapter 11, Chapter 12._

- 15.1 The Incident Lifecycle
- 15.2 Triage Playbooks
- 15.3 Post-Incident Reviews
- 15.4 The Runbook Catalog

---

## Part V — Performance and Cost

### Chapter 16: Performance Troubleshooting Playbook

_Prerequisites: Book 1 Part VI._

- 16.1 A Diagnostic Decision Tree
- 16.2 Slow Job Triage
- 16.3 Shuffle and Skew Firefighting
- 16.4 Memory and Spill Incidents

### Chapter 17: Cost Optimization

_Prerequisites: Chapter 2._

- 17.1 Cost Attribution and Visibility
- 17.2 Spot and Preemptible Capacity
- 17.3 Storage and Data Layout Costs
- 17.4 Right-Sizing Continuously

### Chapter 18: Autoscaling and Dynamic Allocation

_Prerequisites: Book 1 Chapter 23._

- 18.1 Dynamic Allocation in Production
- 18.2 Cluster Autoscaling
- 18.3 Tuning Scaling Signals

---

## Part VI — Security and Governance

### Chapter 19: Authentication and Authorization

_Prerequisites: Book 1 Chapter 31._

- 19.1 Cluster and Application Authentication
- 19.2 Fine-Grained Access Control
- 19.3 Multi-Tenancy

### Chapter 20: Encryption and Network Security

_Prerequisites: Book 1 Chapter 31._

- 20.1 Encryption in Transit
- 20.2 Encryption at Rest
- 20.3 Network Isolation and Firewalls

### Chapter 21: Data Governance and Lineage

_Prerequisites: Book 1 Chapter 13._

- 21.1 Catalogs and Metadata Management
- 21.2 Data Lineage and Provenance
- 21.3 Classification and Access Policies

### Chapter 22: Auditing and Compliance

_Prerequisites: Chapter 19, Chapter 21._

- 22.1 Audit Logging
- 22.2 Regulatory Requirements
- 22.3 Retention and Deletion

---

## Part VII — Maintenance and Evolution

### Chapter 23: Upgrading and Patching Spark

_Prerequisites: Chapter 7._

- 23.1 Version Compatibility
- 23.2 Upgrade Strategies and Testing
- 23.3 Rollback Planning

### Chapter 24: Migrations and Refactoring

_Prerequisites: Book 1 Part III._

- 24.1 RDD to DataFrame Migrations
- 24.2 Hive to Lakehouse Migrations
- 24.3 Platform and Cloud Migrations

### Chapter 25: Runbook and Template Library

_Prerequisites: Chapter 15._

- 25.1 Standard Runbook Format
- 25.2 The Runbook Index
- 25.3 Operational Templates and Checklists

---

## Learning path

```mermaid
flowchart LR
  M[Book 1<br/>Parts I–VI] --> P1[Part I<br/>Foundations]
  P1 --> P2[Part II<br/>Deployment]
  P2 --> P3[Part III<br/>Observability]
  P3 --> P4[Part IV<br/>Reliability]
  P3 --> P5[Part V<br/>Performance & Cost]
  P2 --> P6[Part VI<br/>Security]
  P4 --> P7[Part VII<br/>Maintenance]
```

- Read after (or alongside) Book 1 Parts I–VI.
- Observability (Part III) is a prerequisite for Reliability (IV) and
  Performance & Cost (V).
