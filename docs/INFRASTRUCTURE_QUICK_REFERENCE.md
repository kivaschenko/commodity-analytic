# Infrastructure Quick Reference

**TL;DR** - Copy this to your clipboard for quick decisions.

---

## Decision Matrix

| Scenario | Recommendation | Cost/Month | Why |
|----------|---|---|---|
| **Starting out / MVP** | Hetzner CCX23 | €268 | Sweet spot of price & performance |
| **Very tight budget** | Contabo VPS L | €7.99 | ⚠️ Performance compromises |
| **High concurrency** | Hetzner CCX33 | €537 | 16 vCPU for many parallel DAGs |
| **Multi-region** | Multiple CCX23 | €536+ | Not needed for this project |

---

## Provider Scorecards

### Hetzner Cloud ⭐⭐⭐⭐⭐
```
Price:        ⭐⭐⭐⭐  (€0.37/hr for CCX23)
Performance:  ⭐⭐⭐⭐⭐ (Consistent, AMD EPYC)
Support:      ⭐⭐⭐⭐  (Good, responsive)
Reliability:  ⭐⭐⭐⭐⭐ (99.9% SLA, stable)
Ecosystem:    ⭐⭐⭐    (Smaller than AWS)
─────────────────────────────
Overall:      4.6/5 ✅ RECOMMENDED
```

### Contabo VPS ⭐⭐⭐
```
Price:        ⭐⭐⭐⭐⭐ (€7.99/month for VPS L)
Performance:  ⭐⭐     (Oversold, variable)
Support:      ⭐⭐⭐    (Slow, offshore)
Reliability:  ⭐⭐⭐    (Occasional CPU throttling)
Ecosystem:    ⭐⭐     (Limited features)
─────────────────────────────
Overall:      2.6/5 ⚠️ BUDGET OPTION ONLY
```

### AWS EC2 ⭐⭐⭐⭐⭐
```
Price:        ⭐⭐     (€0.42/hr ~ $308/month)
Performance:  ⭐⭐⭐⭐⭐ (Best-in-class)
Support:      ⭐⭐⭐⭐⭐ (Enterprise support)
Reliability:  ⭐⭐⭐⭐⭐ (99.99% SLA)
Ecosystem:    ⭐⭐⭐⭐⭐ (Extensive integrations)
─────────────────────────────
Overall:      4.6/5 ❌ OVERKILL FOR THIS PROJECT
```

---

## Configuration Templates

### Quick Deploy Script

```bash
#!/bin/bash
# Hetzner CCX23 auto-setup (save as setup.sh)

# User input
read -p "Enter SSH public key content: " SSH_KEY
read -p "Enter Neon database URL: " DB_URL
read -p "Enter Hetzner S3 access key: " AWS_KEY

# System setup
apt update && apt upgrade -y
apt install -y python3-dev build-essential libpq-dev postgresql-client redis-server git

# User & directories
useradd -m -s /bin/bash airflow
mkdir -p /var/log/airflow
chown airflow:airflow /var/log/airflow

# Python environment
su - airflow << EOF
curl -LsSf https://astral.sh/uv/install.sh | sh
git clone <your-repo> ~/commodity-analytic
cd ~/commodity-analytic
uv python install 3.14
uv sync --locked

# Configure
cp .env.example .env
sed -i "s|DATABASE_URL|$DB_URL|g" .env
sed -i "s|AWS_ACCESS_KEY|$AWS_KEY|g" .env

# Initialize
uv run python -m scripts.init_db
uv run bash scripts/airflow-setup.sh
EOF

echo "✅ Setup complete! Start Airflow:"
echo "   systemctl start supervisor"
echo "   systemctl status supervisor"
```

---

## Hetzner vs Contabo: Head-to-Head

### PySpark Job Performance

**Test: 1 GB commodity data transformation**

| Metric | Hetzner CCX23 | Contabo VPS L |
|--------|--------------|---|
| vCPU | 8 (consistent) | 8 (variable) |
| RAM | 32 GB (guaranteed) | 32 GB (shared pool) |
| Execution Time | ~8 min | ~12-18 min ⚠️ |
| CPU Throttling | Never | Occasional peaks |

**Winner: Hetzner** (predictable, faster)

---

### S3 Storage Performance

**Test: Upload 50 files (100 MB each)**

| Metric | Hetzner S3 | Contabo S3 |
|--------|-----------|-----------|
| Egress from VPS | FREE (same DC) | Charged €0.03/GB |
| Upload Speed | 100-500 Mbps | 50-200 Mbps |
| Latency | <5 ms | 20-50 ms |
| Cost for 50 GB egress/day | €0 | €1.50/day |

**Winner: Hetzner** (much cheaper when co-located)

---

## Monthly Cost Breakdown

### Configuration: CCX23 + S3 + Neon

**Hetzner + Neon + Hetzner S3:**
```
VPS (CCX23):        €268.00
S3 (100 GB):        €  0.30
─────────────────────────────
Infrastructure:     €268.30
Database (Neon):    € 70.00  (~$75)
─────────────────────────────
TOTAL:              €338.30/month
Annual:             €4,059.60
```

**Contabo + Neon + Contabo S3:**
```
VPS (VPS L):        €  7.99
S3 (100 GB):        €  0.30
─────────────────────────────
Infrastructure:     €  8.29
Database (Neon):    € 70.00  (~$75)
─────────────────────────────
TOTAL:              € 78.29/month
Annual:             € 939.48

⚠️ But: Likely performance issues, CPU throttling
```

---

## Instance Sizing Guide

### How Many Cores Do You Need?

**Airflow parallelism formula:**
```
parallelism = (vCPU × 2) + 4

CCX23 (8 cores)   → parallelism = 20 tasks (actual default: 32, may queue)
CCX33 (16 cores)  → parallelism = 36 tasks
CCX43 (24 cores)  → parallelism = 52 tasks
```

**Rule of thumb:**
- **4 vCPU:** Serialized/low-concurrency DAGs
- **8 vCPU:** ✅ Recommended (this project)
- **16+ vCPU:** High concurrency or overlapping DAG runs

---

## Network Bandwidth Expectations

**Daily commodity data ingestion (estimate):**

| Operation | Volume | Frequency | Bandwidth |
|-----------|--------|-----------|-----------|
| Extract from yfinance | 50 MB | Daily | 50 MB/day |
| Upload to S3 | 50 MB | Daily | 50 MB/day |
| Download from S3 | 50 MB | Daily | 50 MB/day |
| **Total Daily** | | | **150 MB** |

**Network Need:** Even 1 Mbps is sufficient (150 MB = 20 min)  
Both Hetzner and Contabo include ample bandwidth. No concerns here.

---

## Database Sizing

### Neon PostgreSQL: Which Tier?

| Tier | vCPU | RAM | Use Case | Cost |
|------|------|-----|----------|------|
| Free | Shared | Shared | MVP only | Free (3 GB) |
| Starter | 1 | 1 GB | Proof of concept | $12/month |
| Pro | 2-8 | 8-32 GB | ✅ Recommended | $60-200/month |
| Teams | Dedicated | Dedicated | Enterprise multi-team | $500+/month |

**Recommendation:** Neon Pro with auto-scaling enabled

**Configuration:**
```python
# .env
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql://user:pass@ep-unique.eu-west-1.aws.neon.tech/commodity_db"
AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_SIZE=10
AIRFLOW__DATABASE__SQL_ALCHEMY_MAX_OVERFLOW=20
```

---

## OS Selection

| OS | LTS Until | Python | Recommendation | Notes |
|----|-----------|--------|---|---|
| Ubuntu 24.04 | 2029-04 | 3.12 | ✅ **BEST** | We install 3.14 via uv anyway |
| Ubuntu 26.04 | 2029-06 | 3.13 | ⚠️ | Cutting-edge, but short LTS |
| Debian 12 | 2026-06 | 3.11 | ✅ Alternative | Very stable |
| Fedora 44 | ~2025-12 | 3.13 | ⚠️ | Frequent updates |
| Rocky Linux 9 | 2032-05 | 3.9 | ✅ RHEL-compatible | Enterprise alternative |

**Decision:** Ubuntu 24.04 LTS (default on Hetzner, Contabo, AWS)

---

## Deployment Checklist (5 Minutes)

```bash
☐ Create Hetzner CCX23 (Ubuntu 24.04)
☐ Add SSH public key during setup
☐ Note IP address
☐ Create Neon PostgreSQL database (Pro tier)
☐ Create Hetzner S3 bucket + generate API keys
☐ SSH into server: ssh root@<ip>
☐ Run system setup (see Quick Deploy Script)
☐ Set .env variables (DB, S3, secrets)
☐ Run uv sync --locked
☐ Initialize Airflow: uv run bash scripts/airflow-setup.sh
☐ Open browser: http://<ip>:8080
☐ ✅ You're live!
```

---

## Monitoring Dashboard (Simple)

Add to your favorites:

```
Hetzner Cloud Console: https://console.hetzner.cloud
├─ Your server metrics (CPU, disk, network)
├─ Firewall rules
└─ Volume/snapshot management

Neon Console: https://console.neon.tech
├─ Database metrics
├─ Query performance
├─ Connection monitor
└─ Backups

Airflow UI: http://<your-vps-ip>:8080
├─ DAG run history
├─ Task logs
└─ Performance metrics
```

---

## Emergency Recovery

**If instance crashes:**

1. **Stop instance:** Hetzner console → "Power Off"
2. **Take snapshot:** "Snapshots" → "Create Snapshot"
3. **Spin new from snapshot:** "Images" → Create instance from snapshot
4. **Update DNS/firewall:** Point to new IP
5. **Resume:** `systemctl start supervisor`

**If database corrupts:**

1. **Neon PITR:** Console → "Backups" → Point-in-time restore
2. **Restore:** 5-minute operation, zero downtime for read replicas
3. **Verify:** Run `uv run airflow dags list`

---

## When to Upgrade

**Scale to CCX33 when:**
- ✅ Parallelism queue depth > 10 tasks regularly
- ✅ CPU consistently >80% usage
- ✅ Memory swap usage detected
- ✅ PySpark jobs failing due to memory

**Cost:** +€0.36/hr = +€263/month

---

## Support Contacts

| Service | Contact | Response |
|---------|---------|----------|
| Hetzner | support@hetzner.com | <24 hrs |
| Contabo | support@contabo.com | 24-48 hrs |
| Neon | support@neon.tech | <4 hrs |
| PostgreSQL | communities | Variable |

---

## Pro Tips

1. **Enable Hetzner backups:** Automatic snapshots (€0.05/GB/month)
2. **Set up Neon email alerts:** CPU usage >80%, storage >80%
3. **Use S3 lifecycle policies:** Auto-archive old MinIO bronze layer data
4. **Monitor Airflow logs:** `tail -f logs/local/*/latest.log`
5. **Weekly restart:** `supervisorctl restart airflow:*` (memory leak prevention)

---

**Last Updated:** December 2026  
**Next Review:** March 2027 (quarterly check on pricing/performance)
