# One image for every process (migrate, scheduler, worker); compose picks the command.
FROM python:3.13-slim

ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app

COPY requirements-runtime.txt .
RUN pip install --no-cache-dir -r requirements-runtime.txt

COPY pipeline/ pipeline/
COPY sql/ sql/
COPY companies.yaml profile.yaml ./

RUN useradd --system --no-create-home app
USER app

CMD ["python", "-m", "pipeline.worker"]
