FROM python:3.13-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY requirements.txt /app/requirements.txt
# Use prebuilt cp313 manylinux_2_34_x86_64 wheel only (never trigger Rust compilation)
RUN pip install --no-cache-dir --only-binary=nautilus-trader nautilus-trader==2.0.0rc12 \
    && pip install --no-cache-dir -r /app/requirements.txt

COPY sim_service /app/sim_service
COPY tests /app/tests

EXPOSE 30090

CMD ["uvicorn", "sim_service.app:app", "--host", "0.0.0.0", "--port", "30090"]
