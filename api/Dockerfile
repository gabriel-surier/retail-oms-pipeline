# Same Python as the other images, set by the PYTHON_VERSION build arg of compose.
ARG PYTHON_VERSION=3.12
FROM python:${PYTHON_VERSION}-slim

WORKDIR /app

# setup requirements packages
COPY api/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# setup project modules, the settings come from env_file in compose, not from the image
COPY shared/ ./shared/
COPY api/ ./api/

ENV PYTHONPATH=/app

# run as a non-root user
RUN useradd --no-create-home --shell /usr/sbin/nologin rop
USER rop

EXPOSE 8000

CMD ["uvicorn", "api.rop_api:app", "--host", "0.0.0.0", "--port", "8000"]