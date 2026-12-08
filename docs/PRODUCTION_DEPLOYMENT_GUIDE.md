# Production Deployment Guide - Commodity Analytics Pipeline

**Document Version:** 1.0  
**Last Updated:** December 2026  
**Project:** Commodity Analytics Pipeline (Airflow + PySpark + PostgreSQL Data Warehouse)

---

## Executive Summary

This document provides hardware recommendations, infrastructure comparison, and deployment architecture for running the **Commodity Analytics Pipeline** in production. The project uses Apache Airflow (3.1.8+), PySpark (4.1.1+), PostgreSQL, and object storage for a commodity price analytics system.

**Quick Start Recommendation:**
- **Small-to-Medium Load:** Hetzner CCX23 (8 vCPU, 32GB RAM, €0.37/hr)
- **High Concurrency:** Hetzner CCX33 (16 vCPU, 64GB RAM, €0.73/hr)
- **Storage:** Hetzner S3 (cost-effective, same datacenter)
- **Database:** Neon PostgreSQL 19 (managed, auto-scaling)
- **OS:** Ubuntu 24.04 LTS (stable, long-term support)

---

## Project Architecture Overview

### Key Components
- **Orchestration:** Apache Airflow with Celery Executor
- **Data Processing:** PySpark (distributed processing)
- **Database:** PostgreSQL 19 (warehouse)
- **Object Storage:** S3-compatible (MinIO, Hetzner S3, or Contabo)
- **Cache/Queue:** Redis/Valkey (Celery broker)
- **Concurrency:** Parallelism = 32 tasks (configurable)

### Resource-Intensive Operations
- PySpark jobs (CPU + memory bound)
- Large data transformations (memory intensive)
- Concurrent Airflow tasks (varies by DAG)
- Database warehouse operations

---

## Hardware Requirements by Workload

### Minimum Production Setup (Low Traffic)
| Component | Requirement | Notes |
|-----------|-------------|-------|
| vCPU | 4 cores | Adequate for light workloads, single DAG executions |
| RAM | 16 GB | Minimum for Airflow + PySpark small jobs |
| Storage | 50+ GB SSD | OS + Airflow logs + cache |
| Bandwidth | 1-2 Gbps | Adequate for most scenarios |

**Use Case:** Development staging, proof of concept, light periodic loads

---

### Recommended Production Setup (Medium Traffic)
| Component | Requirement | Notes |
|-----------|-------------|-------|
| vCPU | 8 cores | Comfortable concurrency (parallelism=32 tasks) |
| RAM | 32 GB | PySpark jobs + Airflow workers + PostgreSQL buffer pool |
| Storage | 100+ GB SSD | OS, logs, temporary PySpark spill |
| Bandwidth | 2-5 Gbps | Sufficient for data ingestion and S3 operations |

**Use Case:** Regular daily/weekly DAG executions, commodity price analytics, moderate concurrency

**Estimated DAG Runtime:**
- Extraction DAG: 5-15 minutes (depends on API throttling)
- Transformation: 10-30 minutes (data volume dependent)
- Warehouse Load: 5-10 minutes
- Quality Checks: 5-10 minutes

---

### High-Performance Setup (High Traffic/Complex Analysis)
| Component | Requirement | Notes |
|-----------|-------------|-------|
| vCPU | 16+ cores | High parallelism, overlapping DAG runs |
| RAM | 64+ GB | Multiple large PySpark jobs, optimized buffer pools |
| Storage | 200+ GB SSD | Spill space, extensive logs, intermediate data |
| Bandwidth | 5-10 Gbps | High-volume data transfer |

**Use Case:** Multiple concurrent DAGs, real-time analytics, large historical backfills

---

## Infrastructure Provider Comparison

### Hetzner Cloud (Recommended for Most Cases)

**Advantages:**
- ✅ Excellent price-to-performance ratio (€0.0119/vCPU/hr)
- ✅ CCX (AMD EPYC) instances: reliable, fast storage
- ✅ Hetzner S3 storage in same datacenter (no egress fees)
- ✅ Responsive support, transparent pricing
- ✅ EU-based (better for European commodity data)
- ✅ Auto-scaling load balancers available
- ✅ Snapshots, backups, security groups included

**Disadvantages:**
- ❌ Smaller ecosystem compared to AWS/Azure
- ❌ Limited instance types (but sufficient for this workload)
- ❌ No managed Airflow service (self-hosted required)

**Recommended Instances:**
| Instance | vCPU | RAM | Storage | Price/hr | Use Case |
|----------|------|-----|---------|----------|----------|
| CCX23 | 8 | 32 GB | 160 GB NVMe | €0.37 | **Recommended default** |
| CCX33 | 16 | 64 GB | 240 GB NVMe | €0.73 | High concurrency |
| CCX43 | 24 | 96 GB | 360 GB NVMe | €1.08 | Very large workloads |

**Hetzner S3 Storage:**
- Price: €3.00/TB/month
- Features: AWS S3 API compatible, unlimited storage
- Recommended bucket: `commodity-analytics` (single datacenter)
- Egress: Same datacenter = no charge, public internet = €0.03/GB

**Monthly Cost Estimate (Recommended Setup):**
- CCX23 instance: €268 (730 hrs × €0.37)
- 100 GB S3 storage: €0.30
- **Total: ~€270/month**

---

### Contabo (Budget Alternative)

**Advantages:**
- ✅ Lowest base price point (€3.99/month for VPS M)
- ✅ Unlimited data transfer (some regions)
- ✅ Flexible contracts (no lock-in except 30-day minimum)
- ✅ Large storage allocations standard
- ✅ Contabo Object Storage (S3 compatible)

**Disadvantages:**
- ❌ Performance inconsistent (oversold architecture)
- ❌ CPU throttling on high-load periods
- ❌ Slower storage (HDD in budget tiers)
- ❌ Less mature infrastructure
- ❌ Smaller support community
- ❌ Location variability affects latency

**Recommended Instances:**
| Tier | vCPU | RAM | Storage | Price/month | Performance |
|------|------|-----|---------|-------------|-------------|
| VPS M | 4 | 16 GB | 400 GB | €3.99 | ⚠️ Limited, not recommended for PySpark |
| VPS L | 8 | 32 GB | 800 GB | €7.99 | ⚠️ Adequate with caveats |
| VPS XL | 12 | 48 GB | 1.2 TB | €11.99 | Possible, but inconsistent |

**Contabo Object Storage:**
- Price: €2.99/TB/month
- Features: AWS S3 API compatible
- Recommendation: Use only if already committed to Contabo VPS

**Monthly Cost Estimate:**
- VPS L: €7.99
- Object Storage (100 GB): €0.30
- **Total: ~€8.30/month** ⚠️ But with performance trade-offs

---

### AWS / Azure / GCP

**Not Recommended for This Workload Because:**
- ❌ Significantly higher cost (EC2 m7i.2xlarge ~$0.42/hr USD = $308/month)
- ❌ Overly complex for single-instance deployment
- ❌ Better for distributed Kubernetes/managed services (unnecessary here)
- ✅ Consider only if: multi-region redundancy needed, enterprise requirements exist

---

## Database: Neon PostgreSQL 19

### Why Neon?

**Advantages:**
- ✅ Fully managed PostgreSQL 19
- ✅ Auto-scaling compute (branching for read replicas)
- ✅ Serverless option (scales to zero when idle)
- ✅ Point-in-time recovery included
- ✅ IP allowlist, SSL enforcement
- ✅ No operational overhead

**Pricing (Free tier sufficient for start):**
| Tier | Compute | Storage | Use Case |
|------|---------|---------|----------|
| Free | Shared micro | 3 GB | Development, light workloads |
| Pro | Fixed instance | Pay-per-use | Production (recommended) |
| Teams | Fixed instances | Pay-per-use | Multi-team, high concurrency |

**Recommended Configuration:**
- **Compute:** `compute-optimized-2` (2 vCPU, 8GB RAM) for initial load
- **Storage:** 50 GB (scales automatically)
- **Backups:** Daily (included)
- **Region:** eu-west-1 (Ireland) or eu-central-1 (Germany)

**Estimated Monthly Cost:**
- Compute (compute-optimized-2): $60-120 (varies by usage)
- Storage (50 GB): $12.50
- **Total: ~$75-140/month**

**Connection String Format:**
```
postgresql://user:password@ep-unique.eu-west-1.aws.neon.tech/commodity_db
```

---

## Storage Options Comparison

### Option 1: Hetzner S3 (Recommended)

| Aspect | Details |
|--------|---------|
| **Price** | €3.00/TB/month (€0.003/GB) |
| **Egress** | Free within datacenter, €0.03/GB public |
| **Compatibility** | AWS S3 API (boto3 fully compatible) |
| **Features** | Versioning, lifecycle policies, bucket lock |
| **Recommendation** | **Use this** - same datacenter as compute |

**Configuration:**
```python
# boto3 client configuration
s3_client = boto3.client(
    's3',
    endpoint_url='https://s3.eu-central-1.hetzner.cloud',
    region_name='eu-central-1',
    aws_access_key_id='your_key',
    aws_secret_access_key='your_secret'
)
```

---

### Option 2: Contabo Object Storage

| Aspect | Details |
|--------|---------|
| **Price** | €2.99/TB/month (€0.00299/GB) |
| **Egress** | Unlimited free transfer (special pricing) |
| **Compatibility** | AWS S3 API (mostly compatible) |
| **Features** | Standard S3 operations, CDN optional |
| **Recommendation** | Only if committed to Contabo ecosystem |

**Note:** Egress cost varies by datacenter location.

---

### Option 3: Neon S3 (Not Recommended for Primary)

| Aspect | Details |
|--------|---------|
| **Price** | Storage via Neon database (included in Pro/Teams) |
| **Use Case** | Database backups, not primary object storage |
| **Recommendation** | **Not suitable** for MinIO bronze layer |

---

## Recommended Production Architecture

### Infrastructure Stack

```
┌─────────────────────────────────────────────────────────────┐
│                     Production Deployment                   │
├─────────────────────────────────────────────────────────────┤
│                                                               │
│  ┌────────────────────────────────────────────────────────┐  │
│  │      Hetzner Cloud VPS (CCX23 or CCX33)               │  │
│  │  - Ubuntu 24.04 LTS                                   │  │
│  │  - Apache Airflow 3.1.8 (scheduler + API + workers)   │  │
│  │  - PySpark 4.1.1 (local mode or cluster mode)         │  │
│  │  - PostgreSQL client libraries                        │  │
│  │  - Redis/Valkey (Celery broker)                       │  │
│  └────────────────────────────────────────────────────────┘  │
│           │                              │                   │
│           ├──────────────────┬───────────┤                   │
│           │                  │           │                   │
│    ┌──────▼─────┐    ┌──────▼─────┐  ┌──▼──────────┐        │
│    │ Neon       │    │ Hetzner    │  │  External   │        │
│    │ PostgreSQL │    │ S3 Storage │  │  APIs       │        │
│    │   v19      │    │ (MinIO)    │  │ (yfinance)  │        │
│    └────────────┘    └────────────┘  └─────────────┘        │
│                                                               │
└─────────────────────────────────────────────────────────────┘
```

### Component Breakdown

| Component | Technology | Location | Cost/Month |
|-----------|-----------|----------|-----------|
| Compute | Hetzner CCX23 | eu-central-1 | €268 |
| Database | Neon PostgreSQL 19 | eu-west-1 | $75-140 |
| Object Storage | Hetzner S3 | eu-central-1 | €0.30 |
| **Total** | | | **~€350/month** |

---

## Operating System Recommendation

### Ubuntu 24.04 LTS (Recommended)

**Why Ubuntu 24.04 LTS?**
- ✅ Long-term support until April 2029
- ✅ Python 3.12 included (we need 3.14, but installed via `uv`)
- ✅ Excellent package repository (postgresql-client, redis, etc.)
- ✅ Strong community support
- ✅ Familiar to most DevOps teams
- ✅ Available on Hetzner, Contabo, and all major providers

**System Requirements:**
- Kernel: 6.8+ (included in 24.04)
- glibc: 2.39+ (included)
- OpenSSL: 3.0+ (included)

---

### Alternative OS Considerations

| OS | Recommendation | Notes |
|----|---|---|
| Ubuntu 26.04 | ⚠️ Not LTS (latest, cutting-edge) | Avoid for production unless security updates critical |
| Fedora 44 | ⚠️ Short support window | Reasonable if using latest tooling, frequent updates needed |
| Debian 12 | ✅ Excellent alternative | Very stable, slightly older packages |
| Rocky Linux 9 | ✅ RHEL-compatible | Enterprise-focused, good for RHEL shops |

**Recommendation:** Stick with **Ubuntu 24.04 LTS**

---

## Installation & Deployment Checklist

### Pre-Deployment (Hetzner Setup)

```bash
# 1. Create VPS
# - CCX23 instance (8 vCPU, 32 GB RAM, 160 GB SSD)
# - Ubuntu 24.04 LTS
# - Create SSH key pair locally
# - Configure firewall: open 22 (SSH), 8080 (Airflow UI), 9000 (MinIO if used)

# 2. Initial SSH setup
ssh-keygen -t ed25519 -f ~/.ssh/hetzner_key
# Upload public key to Hetzner console

# 3. Connect & update
ssh -i ~/.ssh/hetzner_key root@<your-ip>
apt update && apt upgrade -y
```

### System Configuration

```bash
# 1. Install system dependencies
apt install -y \
  python3-dev \
  build-essential \
  libpq-dev \
  postgresql-client \
  redis-server \
  git \
  curl \
  wget \
  unzip \
  supervisor

# 2. Create application user
useradd -m -s /bin/bash airflow
usermod -aG sudo airflow

# 3. Install uv (Python package manager)
curl -LsSf https://astral.sh/uv/install.sh | sh

# 4. Configure swap (important for PySpark)
# Create 8GB swap file
fallocate -l 8G /swapfile
chmod 600 /swapfile
mkswap /swapfile
swapon /swapfile
echo '/swapfile none swap sw 0 0' >> /etc/fstab
```

### Application Deployment

```bash
# 1. Clone repository
su - airflow
git clone <your-repo> ~/commodity-analytic
cd ~/commodity-analytic

# 2. Install Python environment
uv python install 3.14
uv sync --locked

# 3. Configure environment
cp .env.example .env
# Edit .env with Hetzner S3 credentials and Neon database URL
nano .env

# 4. Initialize Airflow database
uv run python -m scripts.init_db
uv run bash scripts/airflow-setup.sh

# 5. Start services (using supervisor for production)
# See supervisor configuration in next section
```

### Production Process Management

**Using Supervisor (Recommended for durability):**

Create `/etc/supervisor/conf.d/airflow.conf`:

```ini
[program:airflow-scheduler]
user=airflow
directory=/home/airflow/commodity-analytic
command=/home/airflow/.local/bin/uv run airflow scheduler
stdout_logfile=/var/log/airflow/scheduler.log
stderr_logfile=/var/log/airflow/scheduler.error.log
autostart=true
autorestart=true
startsecs=10
stopwaitsecs=10

[program:airflow-webserver]
user=airflow
directory=/home/airflow/commodity-analytic
command=/home/airflow/.local/bin/uv run airflow webserver -p 8080
stdout_logfile=/var/log/airflow/webserver.log
stderr_logfile=/var/log/airflow/webserver.error.log
autostart=true
autorestart=true
startsecs=10
stopwaitsecs=10

[program:airflow-triggerer]
user=airflow
directory=/home/airflow/commodity-analytic
command=/home/airflow/.local/bin/uv run airflow triggerer
stdout_logfile=/var/log/airflow/triggerer.log
stderr_logfile=/var/log/airflow/triggerer.error.log
autostart=true
autorestart=true
startsecs=10
stopwaitsecs=10

[program:airflow-celery-worker]
user=airflow
directory=/home/airflow/commodity-analytic
command=/home/airflow/.local/bin/uv run airflow celery worker
stdout_logfile=/var/log/airflow/celery.log
stderr_logfile=/var/log/airflow/celery.error.log
autostart=true
autorestart=true
startsecs=10
stopwaitsecs=10

[group:airflow]
programs=airflow-scheduler,airflow-webserver,airflow-triggerer,airflow-celery-worker
```

```bash
# Start supervisor
sudo systemctl enable supervisor
sudo systemctl start supervisor
sudo supervisorctl reread
sudo supervisorctl update
sudo supervisorctl start airflow:*
```

---

## Network & Security Configuration

### Firewall Rules (Hetzner)

| Port | Service | Access | Purpose |
|------|---------|--------|---------|
| 22 | SSH | Your IP only | Remote administration |
| 8080 | Airflow UI | Your IP / VPN | Airflow web interface |
| 6379 | Redis | Localhost only | Celery broker (internal) |
| 5432 | PostgreSQL | Neon only (not local) | Database (remote) |
| 9000 | MinIO | Localhost only | Object storage (internal) |

### Hetzner Firewall Configuration

```bash
# Via hcloud CLI
hcloud firewall create --name airflow-fw \
  --rules direction=in,port=22,protocol=tcp,source_ips=YOUR_IP/32 \
  --rules direction=in,port=8080,protocol=tcp,source_ips=YOUR_IP/32 \
  --rules direction=out,protocol=tcp,destination_ips=0.0.0.0/0

# Attach to server
hcloud firewall attach-to-resource --server <server-id> airflow-fw
```

### Environment Variables (.env)

```bash
# .env configuration for production
AIRFLOW_HOME=/home/airflow/commodity-analytic
AIRFLOW_CORE_EXECUTOR=CeleryExecutor
AIRFLOW_CORE_PARALLELISM=32
AIRFLOW_CORE_MAX_ACTIVE_TASKS_PER_DAG=16

# Neon PostgreSQL
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql://user:pass@ep-unique.eu-west-1.aws.neon.tech/commodity_db

# Hetzner S3
AWS_S3_ENDPOINT=https://s3.eu-central-1.hetzner.cloud
AWS_ACCESS_KEY_ID=your_access_key
AWS_SECRET_ACCESS_KEY=your_secret_key
AWS_DEFAULT_REGION=eu-central-1

# Airflow settings
AIRFLOW_CORE_FERNET_KEY=<generated_key>
AIRFLOW_CORE_LOAD_EXAMPLES=false
AIRFLOW__LOGGING__LOG_LEVEL=INFO
```

---

## Monitoring & Maintenance

### Key Metrics to Monitor

```
CPU Usage: Target <70% average (parallelism=32 DAGs)
Memory: Target <80% usage
Disk I/O: Monitor PySpark spill operations
Database Connections: Monitor Neon connection pool
S3 Operations: Monitor request count, bandwidth
```

### Recommended Monitoring Tools

1. **System Monitoring:**
   - `htop` or `Prometheus + Grafana` (overkill for single instance)
   - Hetzner cloud dashboard (built-in metrics)

2. **Airflow Monitoring:**
   - Airflow UI (native logs, DAG runs)
   - Airflow email alerts on task failure
   - Slack notifications (via airflow-slack-operator)

3. **Database Monitoring:**
   - Neon dashboard (CPU, connections, storage)
   - Query performance monitoring in Airflow logs

### Scheduled Maintenance

```bash
# Weekly: Update packages
apt update && apt upgrade -y

# Monthly: Rotate logs, cleanup old Airflow logs
find /home/airflow/commodity-analytic/logs -mtime +30 -delete

# Quarterly: Database VACUUM and ANALYZE (Neon handles auto-vacuum)
psql -h ep-unique.eu-west-1.aws.neon.tech -U user -d commodity_db -c "VACUUM ANALYZE;"
```

---

## Cost Summary

### Monthly Operational Cost (Recommended Setup)

| Item | Quantity | Unit Price | Monthly |
|------|----------|-----------|---------|
| Hetzner CCX23 | 1 | €0.37/hr | €268 |
| Hetzner S3 (100 GB) | 100 | €3.00/TB | €0.30 |
| Neon PostgreSQL 19 | 1 | $75-140 | $75-140 (~€70-130) |
| **Total** | | | **€338-398** |

### Annual Cost
- **Recommended:** ~€4,100/year
- **Budget (Contabo):** ~€100-150/year ⚠️ (performance trade-offs)
- **Premium (CCX33):** ~€6,500/year

---

## Scaling Recommendations

### Horizontal Scaling (When Needed)

If single instance becomes bottleneck:

1. **Split Airflow & Celery Workers:**
   - Airflow scheduler/webserver on CCX23
   - Dedicated Celery workers on separate CCX23 (or CCX13 for cost)
   - Load balancer in front

2. **Kubernetes Migration (Future):**
   - If concurrency needs exceed 128 tasks
   - Deploy on Hetzner Kubernetes (hcloud k3s) or external Kubernetes

3. **Database Scaling:**
   - Neon auto-scales compute
   - Add read replicas for heavy analytics queries
   - Implement connection pooling (PgBouncer)

---

## Troubleshooting Guide

### Common Issues

**Issue: OOM Killer terminating PySpark jobs**
```bash
# Solution: Increase swap or reduce parallelism
# Check: free -h, grep -i killed /var/log/syslog
# Fix: Increase CCX instance size or reduce DAG parallelism
```

**Issue: Slow S3 uploads/downloads**
```bash
# Check: speedtest-cli, hcloud server metrics
# Likely: Network saturation during peak times
# Solution: Optimize batch sizes, stagger DAG start times
```

**Issue: Airflow scheduler lagging**
```bash
# Check: airflow dag list, DAG parse time
# Solution: Reduce DAG complexity, optimize parsing
# Monitor: Airflow logs, check serialization overhead
```

---

## Disaster Recovery

### Backup Strategy

1. **Database (Neon):**
   - Automatic daily backups (retention: 7-30 days)
   - Point-in-time recovery included
   - Action: Restore from Neon console

2. **Code & Configuration:**
   - Git repository (GitHub/GitLab)
   - `.env` file → encrypted backup to S3
   - Action: Git checkout + restore `.env`

3. **Application Data (S3):**
   - Versioning enabled on MinIO buckets
   - Hetzner snapshots (weekly)
   - Action: Restore from S3 version history

### RTO/RPO Targets

- **RTO (Recovery Time Objective):** < 1 hour
- **RPO (Recovery Point Objective):** < 24 hours (daily DAG runs)

---

## Conclusion

**Recommended Production Configuration:**
- **Compute:** Hetzner CCX23 (€268/month)
- **Storage:** Hetzner S3 (€0.30/month)
- **Database:** Neon PostgreSQL 19 (€75-140/month)
- **OS:** Ubuntu 24.04 LTS
- **Total:** ~€350-400/month
- **Performance:** Sufficient for concurrent DAGs, commodity analytics, historical backfills

This setup balances **cost-effectiveness, performance, and operational simplicity** for a production Commodity Analytics Pipeline.

---

## References & Links

- **Hetzner Cloud:** https://www.hetzner.com/cloud
- **Contabo VPS:** https://contabo.com
- **Neon PostgreSQL:** https://neon.tech
- **Apache Airflow Docs:** https://airflow.apache.org/docs/
- **PySpark Documentation:** https://spark.apache.org/docs/latest/
- **Ubuntu 24.04 LTS:** https://releases.ubuntu.com/24.04/

---

**Questions or updates needed?** Review this document quarterly as:
- Project workload evolves
- Infrastructure pricing changes
- New managed services become available
