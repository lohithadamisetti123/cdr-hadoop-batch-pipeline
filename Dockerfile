FROM python:3.11-slim

WORKDIR /app

COPY run_pipeline.sh /app/run_pipeline.sh
COPY src /app/src

RUN apt-get update \
    && apt-get install -y --no-install-recommends bash \
    && chmod +x /app/run_pipeline.sh \
    && chmod +x /app/src/data/generate_records.sh \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV PATH="/app:${PATH}"

CMD ["bash"]
