FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONPATH=/app

WORKDIR /app

# Root requirements are the bot's runtime (aiogram 2.x, aiohttp, pymysql,
# Telethon); the LB adds only the Redis client.
COPY requirements.txt ./requirements.txt
COPY loadbalancer/requirements-lb.txt ./loadbalancer/requirements-lb.txt
RUN pip install --no-cache-dir \
        -r requirements.txt \
        -r loadbalancer/requirements-lb.txt

# Runtime files only. Do not `COPY . .`: loadbalancer/.env must not
# end up in the image.
COPY main.py database.py settings.json orders.json ./
COPY loadbalancer/__init__.py ./loadbalancer/__init__.py
COPY loadbalancer/engine_pool.py ./loadbalancer/engine_pool.py
COPY loadbalancer/error_taxonomy.py ./loadbalancer/error_taxonomy.py
COPY loadbalancer/lb ./loadbalancer/lb
COPY loadbalancer/scripts ./loadbalancer/scripts

# database.py switches _DATA_DIR to /data when it exists. The compose volume is
# mounted here; creating the mount point makes a bare `docker run` behave the
# same way.
RUN mkdir -p /data

CMD ["python", "-m", "loadbalancer.lb.worker"]
