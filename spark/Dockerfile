FROM spark:3.5.7-scala2.12-java17-python3-ubuntu

USER root

WORKDIR /opt/spark-apps
COPY . /opt/spark-apps

RUN pip3 install --no-cache-dir -r /opt/spark-apps/requirements.txt

# Ensure checkpoint + ivy dirs are writable (optional but recommended)
RUN mkdir -p /opt/spark/checkpoints /tmp && chmod -R 777 /opt/spark/checkpoints /tmp

USER 185
