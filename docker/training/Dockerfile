# Python, Java and METS-R SIM in one Linux container, for reinforcement learning.
#
#     docker build --pull -t metsr-train docker/training
#     docker run --rm --init --shm-size 1g -v "$PWD:/repo" metsr-train \
#         python tutorials/train_policy.py TrafficSignal-v0 --runs 3 --backend java
#
# The simulators run as plain Java processes next to the learner. On Windows and macOS
# this avoids the slow connection between the host and Docker's virtual machine.
ARG SIMULATOR=ghcr.io/umnilab/mets-r_sim:java25
FROM ${SIMULATOR} AS simulator

FROM python:3.12-slim
COPY --from=simulator /opt/java/openjdk /opt/java/openjdk
COPY --from=simulator /opt/metsr /opt/metsr
RUN pip install --no-cache-dir torch==2.13.0 --index-url https://download.pytorch.org/whl/cpu
RUN pip install --no-cache-dir gymnasium==1.3.0 stable-baselines3==2.9.2 scipy "websockets>=14" \
    shapely matplotlib psutil pyproj Pillow networkx
ENV JAVA_HOME=/opt/java/openjdk PATH=/opt/java/openjdk/bin:$PATH METSR_SIMULATOR_JAR=/opt/metsr/mets-r.jar \
    PYTHONPATH=/repo/src PYTHONDONTWRITEBYTECODE=1 HOME=/tmp
WORKDIR /repo
