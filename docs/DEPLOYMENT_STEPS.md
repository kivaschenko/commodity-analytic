# Step-by-Step Deployment Guide

**Complete walk-through for deploying Commodity Analytics to production on Hetzner.**

---

## Part 1: Pre-Deployment Setup (30 minutes)

### Step 1: Create Accounts & Services

#### 1.1 Hetzner Cloud Account
- Go to: https://www.hetzner.com/cloud
- Create account (email verified)
- Add payment method (credit card)
- Create new project: `commodity-analytics`

#### 1.2 Neon PostgreSQL Account
- Go to: https://neon.tech
- Sign up (or use GitHub SSO)
- Create project: `commodity-db`
- Select region: **eu-west-1** (Ireland) [or eu-central-1]
- Keep **Pro** tier selected

#### 1.3 Generate SSH Key Pair (Local Machine)

```bash
# On YOUR laptop/desktop (NOT on the server)
ssh-keygen -t ed25519 -f ~/.ssh/hetzner_key -C "your-email@example.com"
# Press Enter twice (no passphrase for automation, or add one if needed)

# View public key
cat ~/.ssh/hetzner_key.pub
# Output: ssh-ed25519 AAAAC3Nz... your-email@example.com
```

---

### Step 2: Create Hetzner VPS

**In Hetzner Cloud Console:**

1. **Dashboard** → Click "Create Server"
2. **Location:** EU-Central (Falkenstein) [closest to Germany]
3. **Image:** Ubuntu 24.04 (x64)
4. **Type:** CCX23 (8 vCPU, 32 GB RAM, 160 GB SSD) = €0.37/hr
5. **SSH Keys:** Add public key
   - Paste the content of `~/.ssh/hetzner_key.pub`
   - Name: `my-hetzner-key`
6. **Volumes:** Skip (included in CCX23)
7. **Firewalls:** Skip for now (configure later)
8. **Labels:** Add `env=production, app=airflow`
9. **Name:** `commodity-analytics-prod`
10. Click **Create & Buy Now**

**Wait 1-2 minutes for server to boot.**

**Note the IP address:** `IP_ADDR=1.2.3.4` (example)

---

### Step 3: Verify SSH Access

```bash
# Test SSH connection
ssh -i ~/.ssh/hetzner_key root@1.2.3.4

# Expected: Welcome message
# Should NOT ask for password (key-based auth confirmed)

# If fails, check:
# - IP address correct?
# - Public key uploaded?
# - Waiting 2+ minutes after server creation?
```

---

## Part 2: Server Configuration (20 minutes)

### Step 4: Initial Server Setup

```bash
# SSH into server
ssh -i ~/.ssh/hetzner_key root@1.2.3.4

# Create alias for convenience
alias ssh_prod='ssh -i ~/.ssh/hetzner_key root@1.2.3.4'
ssh_prod
```

**Once connected as root:**

```bash
# 1. Update system
apt update && apt upgrade -y

# 2. Install dependencies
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
  supervisor \
  htop

# 3. Create airflow user
useradd -m -s /bin/bash airflow
usermod -aG sudo airflow

# 4. Create log directory
mkdir -p /var/log/airflow
chown airflow:airflow /var/log/airflow
chmod 755 /var/log/airflow

# 5. Configure swap (8 GB for PySpark spill)
# Check current swap
free -h
# If <2GB, create swap:
fallocate -l 8G /swapfile
chmod 600 /swapfile
mkswap /swapfile
swapon /swapfile
echo '/swapfile none swap sw 0 0' >> /etc/fstab

# 6. Verify
free -h  # Should show 8GB swap
```

---

### Step 5: Configure Firewall

**Still as root:**

```bash
# UFW firewall rules (Hetzner default firewall)
ufw default deny incoming
ufw default allow outgoing
ufw allow 22/tcp    # SSH
ufw allow 8080/tcp  # Airflow UI (from your IP)
ufw enable

# Verify
ufw status
# Status: active
```

---

## Part 3: Configure External Services (15 minutes)

### Step 6: Neon PostgreSQL Setup

**In Neon Console:**

1. Create database → auto-created as `neondb`
2. Click "Connection string" → "Connection parameters"
3. Copy connection string:
   ```
   postgresql://user:password@ep-unique.eu-west-1.aws.neon.tech/neondb
   ```
4. **Save this somewhere safe** (you'll need it in .env)

**Test connection (from your laptop):**

```bash
# Install psql if needed
# macOS: brew install postgresql
# Ubuntu: apt install postgresql-client
# Windows: Use Windows Subsystem for Linux or Git Bash

psql postgresql://user:password@ep-unique.eu-west-1.aws.neon.tech/neondb
# Should connect successfully
# Type: \q to exit
```

---

### Step 7: Hetzner S3 Setup

**In Hetzner Cloud Console:**

1. **Left sidebar** → "S3 Buckets"
2. **Create Bucket:**
   - Name: `commodity-analytics-prod`
   - Location: **EU-Central** (same as your VPS)
3. **API Tokens:**
   - Go to "Security" → "API Tokens"
   - Click "Generate Token"
   - Restrict to "S3" permission
   - Name: `commodity-analytics-s3`
4. **Save the credentials:**
   - Access Key ID: `xxxxx`
   - Secret Access Key: `yyyyy`

**Test S3 access (from your laptop):**

```bash
# Install AWS CLI
# macOS: brew install awscli
# Ubuntu: apt install awscli
# Windows: Use WSL or Git Bash

aws configure --profile hetzner-s3
# AWS Access Key ID: xxxxx
# AWS Secret Access Key: yyyyy
# Default region: eu-central-1
# Default output: json

# Test
aws s3 --profile hetzner-s3 --endpoint-url https://s3.eu-central-1.hetzner.cloud ls
# Should list your bucket: commodity-analytics-prod
```

---

## Part 4: Deploy Application (30 minutes)

### Step 8: Clone & Setup Project

**SSH back to server as airflow user:**

```bash
ssh_prod
su - airflow

# Verify you're airflow user
whoami
# Output: airflow
pwd
# Output: /home/airflow
```

**Clone repository:**

```bash
# Clone your repo
git clone https://github.com/kivaschenko/commodity-analytic.git
cd commodity-analytic

# Verify structure
ls -la
# Should see: dags/, docs/, requirements.txt, etc.
```

---

### Step 9: Install Python Environment

```bash
# Install uv (Python package manager)
curl -LsSf https://astral.sh/uv/install.sh | sh
source $HOME/.cargo/env

# Verify
uv --version
# Output: uv X.X.X

# Install Python 3.14 & dependencies
uv python install 3.14
uv sync --locked

# This may take 3-5 minutes (first time)
# Verify after:
uv run python --version
# Output: Python 3.14.x
```

---

### Step 10: Configure Environment Variables

```bash
# Create .env file
cp .env.example .env

# Edit .env with your actual values
nano .env
```

**Replace these placeholders in .env:**

```bash
# Database - from Neon Console
AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql://user:password@ep-unique.eu-west-1.aws.neon.tech/neondb"

# S3 credentials - from Hetzner
AWS_S3_ENDPOINT="https://s3.eu-central-1.hetzner.cloud"
AWS_ACCESS_KEY_ID="your_access_key"
AWS_SECRET_ACCESS_KEY="your_secret_key"
AWS_DEFAULT_REGION="eu-central-1"

# Airflow settings
AIRFLOW_HOME="/home/airflow/commodity-analytic"
AIRFLOW_CORE_EXECUTOR="CeleryExecutor"
AIRFLOW_CORE_PARALLELISM="32"
AIRFLOW_CORE_LOAD_EXAMPLES="false"

# Generate a Fernet key for encryption
# Run this command in terminal, copy output to below
AIRFLOW__CORE__FERNET_KEY="<generated_key_here>"

# Admin user (for Airflow web UI)
AIRFLOW_ADMIN_USER="admin"
AIRFLOW_ADMIN_PASS="<create_secure_password>"
AIRFLOW_ADMIN_EMAIL="your-email@example.com"

# API Server
AIRFLOW_API_SERVER_PORT="8080"
```

**To generate Fernet key, run once:**

```bash
uv run python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
# Output: gAAAAABx...= (copy this)
```

**Save .env** (Ctrl+O, Enter, Ctrl+X in nano)

---

### Step 11: Initialize Airflow Database

```bash
# Load environment variables
set -a
source .env
set +a
source scripts/airflow-env.sh

# Initialize Airflow database
uv run python -m scripts.init_db

# This creates tables in Neon
# Should complete in <30 seconds
```

**Troubleshooting if fails:**

```bash
# Check database connection
uv run python -c "import sqlalchemy; print(sqlalchemy.create_engine('$AIRFLOW__DATABASE__SQL_ALCHEMY_CONN').connect())"

# Should NOT show errors
```

---

### Step 12: Create Airflow Admin User & Initialize

```bash
# Setup Airflow (creates admin user)
uv run bash scripts/airflow-setup.sh

# Should complete with message:
# "Admin user created successfully"
```

---

## Part 5: Start Services (10 minutes)

### Step 13: Configure Supervisor (Process Manager)

**Still as airflow user, create supervisor config:**

```bash
# Create config file
sudo nano /etc/supervisor/conf.d/airflow.conf
```

**Paste this configuration:**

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
redirect_stderr=false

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
redirect_stderr=false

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
redirect_stderr=false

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
redirect_stderr=false

[group:airflow]
programs=airflow-scheduler,airflow-webserver,airflow-triggerer,airflow-celery-worker
priority=999
```

**Save** (Ctrl+O, Enter, Ctrl+X)

---

### Step 14: Start Supervisor & Airflow

```bash
# As root (exit airflow user first)
exit
# Now as root

# Enable supervisor on boot
sudo systemctl enable supervisor
sudo systemctl restart supervisor

# Wait 10 seconds
sleep 10

# Check status
sudo supervisorctl status

# Expected output:
# airflow-scheduler                RUNNING   pid xxxxx, uptime x:xx:xx
# airflow-webserver                RUNNING   pid xxxxx, uptime x:xx:xx
# airflow-triggerer                RUNNING   pid xxxxx, uptime x:xx:xx
# airflow-celery-worker            RUNNING   pid xxxxx, uptime x:xx:xx
```

**If any process shows FATAL, check logs:**

```bash
# Check logs
tail -50 /var/log/airflow/webserver.log
tail -50 /var/log/airflow/scheduler.log

# Restart supervisor
sudo supervisorctl restart airflow:*
```

---

## Part 6: Verify Deployment (10 minutes)

### Step 15: Access Airflow UI

**In your web browser:**

```
http://1.2.3.4:8080
```

**Login with:**
- Username: `admin` (or what you set in AIRFLOW_ADMIN_USER)
- Password: (what you set in AIRFLOW_ADMIN_PASS)

**Verify:**
- ✅ DAGs appear in list (extraction_dag, warehouse_load_dag, etc.)
- ✅ No error messages in top banner
- ✅ "Recent DAG Runs" section visible

---

### Step 16: Test Database Connection

**SSH back to server:**

```bash
ssh_prod
su - airflow
cd commodity-analytic

set -a
source .env
set +a

# Test database
uv run python -c "
from sqlalchemy import create_engine
engine = create_engine('$AIRFLOW__DATABASE__SQL_ALCHEMY_CONN')
with engine.connect() as conn:
    result = conn.execute('SELECT 1')
    print('✅ Database connected successfully')
"
```

---

### Step 17: Test S3 Connection

```bash
# Test S3 upload
uv run python -c "
import boto3
s3 = boto3.client(
    's3',
    endpoint_url='$AWS_S3_ENDPOINT',
    aws_access_key_id='$AWS_ACCESS_KEY_ID',
    aws_secret_access_key='$AWS_SECRET_ACCESS_KEY'
)
response = s3.list_buckets()
print(f'✅ S3 connected: {len(response[\"Buckets\"])} buckets found')
for b in response['Buckets']:
    print(f'   - {b[\"Name\"]}')
"
```

---

### Step 18: Trigger Test DAG

**In Airflow UI:**

1. Click on **extraction_dag**
2. Click **Trigger DAG** button
3. Click **Trigger** in confirmation dialog
4. Wait 30 seconds
5. Refresh page - should see DAG run appear
6. Click run → check task logs

**Expected:** DAG starts running, tasks begin executing

---

## Part 7: Post-Deployment (Ongoing)

### Step 19: Set Up Monitoring

**Check logs periodically:**

```bash
# SSH to server
ssh_prod

# View Airflow scheduler logs (real-time)
tail -f /var/log/airflow/scheduler.log

# View webserver logs
tail -f /var/log/airflow/webserver.log

# System resource usage
htop
# Press 'q' to exit

# Check disk space
df -h
# Should show 160 GB (CCX23 size) with ~100 GB free
```

---

### Step 20: Set Up Email Notifications

**In Airflow UI** (optional, for failure alerts):

1. **Admin** → **Connections**
2. **Create** → Type: `email`
3. **Connection Id:** `email_default`
4. **Host:** `smtp.gmail.com` (or your email provider)
5. **Port:** `587`
6. **User:** your@email.com
7. **Password:** (app password, not regular password)
8. **Extra:** `{"smtp_starttls": true, "smtp_ssl": false}`
9. Save

---

### Step 21: Configure Backups

**Neon automatically backs up daily.**

**To backup S3 data:**

```bash
# SSH to server
ssh_prod
su - airflow

# Manual backup to external location
aws s3 --profile commodity sync s3://commodity-analytics-prod ./backup_$(date +%Y%m%d).tar.gz

# Or setup cron job (run weekly)
crontab -e
# Add line:
# 0 2 * * 0 aws s3 sync s3://commodity-analytics-prod ~/backups/

# Check cron was added
crontab -l
```

---

## Troubleshooting Quick Reference

### "Connection refused" on 8080
```bash
# Check if webserver is running
sudo supervisorctl status airflow-webserver
# If not running: sudo supervisorctl start airflow-webserver
# Check logs: tail /var/log/airflow/webserver.log
```

### "Database error" in Airflow UI
```bash
# Verify database connection string in .env
# Test connection
psql postgresql://user:pass@ep-unique.eu-west-1.aws.neon.tech/neondb
# If fails: check Neon console for IP allowlist
```

### "S3 access denied"
```bash
# Verify credentials in .env
# Test S3 access
aws s3 --profile commodity ls
# If fails: regenerate Hetzner S3 API token
```

### "Out of memory" or "PySpark failed"
```bash
# Check memory usage
free -h
# If <10GB free: increase CCX instance or reduce parallelism
# Edit .env: AIRFLOW_CORE_PARALLELISM=16
# Restart: sudo supervisorctl restart airflow:*
```

---

## Final Checklist

```bash
☑ Hetzner VPS created (CCX23)
☑ SSH key added & working
☑ Neon PostgreSQL created
☑ Hetzner S3 bucket created & API tokens generated
☑ System packages installed
☑ Python 3.14 installed via uv
☑ Project cloned to /home/airflow
☑ .env configured with all credentials
☑ Airflow database initialized
☑ Supervisor configured and running
☑ Airflow UI accessible (http://IP:8080)
☑ Database connection verified
☑ S3 connection verified
☑ Test DAG triggered successfully
☑ Monitoring/logs reviewed
☑ Firewall configured
☑ Backups scheduled
☑ ✅ DEPLOYMENT COMPLETE
```

---

## Next Steps

1. **Monitor for 24 hours** - Check logs, verify DAGs run
2. **Schedule DAG triggers** - Set up cron-based scheduling if needed
3. **Configure alerts** - Email notifications for failures
4. **Document runbooks** - Create troubleshooting guides for your team
5. **Plan scaling** - If performance issues appear, upgrade to CCX33

---

**Questions?** Check the PRODUCTION_DEPLOYMENT_GUIDE.md for detailed explanations.

**Deployed successfully?** Create a summary of your infrastructure for future reference!
