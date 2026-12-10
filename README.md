# Students ERA — AWS Backend Deployment

This directory contains the AWS-ready Express + Socket.IO backend (without `ngrok.exe` or Windows-specific scripts).

## Contents

- `server.js` — Express + Socket.IO server with `GET /health`, environment-driven `PUBLIC_URL` / `CORS_ORIGIN` / `PORT`, and graceful `SIGINT`/`SIGTERM` shutdown.
- `package.json` — Production dependencies.
- `Dockerfile` & `.dockerignore` — Container image (`node:20-alpine`) with built-in `/health` check.
- `docker-compose.yml` — Runs the container with persistent `./data` and `./uploads` volumes.
- `nginx.conf` — Reverse proxy template with WebSocket (`Upgrade`) support and 15 MB upload limit.
- `.env.example` — Environment variable template.
- `deploy-ec2.sh` — Quick start script for EC2.

## Option 1: Deploy on AWS EC2 (Recommended)

Because this backend stores state in `data/db.json`, saves uploaded files in `uploads/`, and maintains persistent Socket.IO WebSocket connections, an EC2 instance with Docker Compose is the simplest and most reliable setup.

### 1. Launch an EC2 Instance
- **AMI**: Ubuntu 24.04 LTS (or Amazon Linux 2023)
- **Security Group Inbound Rules**:
  - `22` (SSH) from your IP
  - `80` (HTTP) and `443` (HTTPS) from `0.0.0.0/0` (if using Nginx)
  - Or `3000` (Custom TCP) from `0.0.0.0/0` if testing directly without Nginx

### 2. Install Docker & Docker Compose on EC2 (Ubuntu)
```bash
sudo apt-get update
sudo apt-get install -y docker.io docker-compose-v2 nginx
sudo usermod -aG docker "$USER"
newgrp docker
```

### 3. Clone and Configure
```bash
git clone https://github.com/Manideep-official/C-web.git
cd C-web/aws-backend
cp .env.example .env
nano .env
```

Set `PUBLIC_URL` to your EC2 public URL or domain (no trailing slash), for example:
```env
PORT=3000
PUBLIC_URL=https://api.yourdomain.com
CORS_ORIGIN=https://your-frontend-domain.com
```

### 4. Start the Backend
```bash
chmod +x deploy-ec2.sh
./deploy-ec2.sh
```

Verify it is healthy:
```bash
curl http://127.0.0.1:3000/health
```

### 5. Configure Nginx + HTTPS (Optional, Recommended for Production)
```bash
sudo cp nginx.conf /etc/nginx/sites-available/students-era
# Edit server_name in /etc/nginx/sites-available/students-era
sudo ln -s /etc/nginx/sites-available/students-era /etc/nginx/sites-enabled/
sudo nginx -t && sudo systemctl reload nginx
```
For HTTPS with Let's Encrypt:
```bash
sudo apt-get install -y certbot python3-certbot-nginx
sudo certbot --nginx -d your-api-domain.com
```

## Option 2: AWS ECS Fargate / App Runner

You can build and push `Dockerfile` to Amazon ECR:
```bash
docker build -t students-era-backend ./aws-backend
```
Configure:
- **Port**: `3000`
- **Health Check Path**: `/health`
- **Environment Variables**: `PORT=3000`, `PUBLIC_URL`, `CORS_ORIGIN`
- **Persistent Storage**: Mount Amazon EFS to `/app/data` and `/app/uploads` (single task/instance recommended so `db.json` and Socket.IO state stay consistent).

## Connect the Frontend

In the root project's `.env.local` (or hosting environment variables), point `VITE_BACKEND_URL` to your AWS backend URL:
```env
VITE_BACKEND_URL=https://api.yourdomain.com
```
