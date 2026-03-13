FROM eclipse-temurin:21-jdk-jammy

LABEL maintainer="property-feed-pipeline"
LABEL description="Pyspark property feed pipeline"

# Install Python 3.11 + procps (provides `ps`, required by PySpark startup scripts)
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        python3.11 \
        python3.11-dev \
        python3-pip \
        procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* && \
    ln -sf /usr/bin/python3.11 /usr/bin/python && \
    ln -sf /usr/bin/python3.11 /usr/bin/python3 && \
    python3.11 -m pip install --upgrade pip

ENV JAVA_HOME=/opt/java/openjdk
ENV PATH="${JAVA_HOME}/bin:${PATH}"

WORKDIR /app
COPY requirements.txt .
RUN python3.11 -m pip install --no-cache-dir -r requirements.txt && \
    python3.11 -m pip install --no-cache-dir pytest
    
COPY main.py .
COPY test_main.py .
COPY logger.py .

RUN mkdir -p /app/data /app/output /app/logs

RUN useradd --create-home --shell /bin/bash appuser && \
    chown -R appuser:appuser /app
USER appuser

CMD ["python", "main.py"]