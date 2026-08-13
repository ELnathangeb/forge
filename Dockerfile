FROM python:3.11-slim

WORKDIR /app

# Copy only what's needed to install the package before the rest of the
# source, so dependency installation is cached across builds unless
# pyproject.toml itself changes.
COPY pyproject.toml README.md ./
COPY src/ src/

RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir .

# examples/ isn't part of the installed package but holds the demo and
# worker entrypoints used as container commands.
COPY examples/ examples/

ENV PYTHONUNBUFFERED=1

# Default command runs the end-to-end demo. docker-compose.yml overrides
# this per-service (uvicorn for the API, examples/worker.py for workers).
CMD ["python", "examples/demo.py"]
