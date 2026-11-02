FROM python:3.11-slim

# Heroku captures stdout; unbuffered output makes `heroku logs --tail` live.
ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["python", "main.py"]
