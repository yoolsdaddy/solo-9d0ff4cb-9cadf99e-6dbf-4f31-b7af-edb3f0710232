FROM python:3.12-slim

WORKDIR /srv/control
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY scripts ./scripts

EXPOSE 5000
CMD ["python", "-m", "app.web"]
