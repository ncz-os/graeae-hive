# hive-worker: the per-host poller (PRODUCT-RELEASE-PLAN-20261111 2.4), as it runs today.
#
# The thin worker (plan section 8) does not exist yet, and the running worker lives on the rollout
# line, not in this tree: deploy/hive_worker.py here is a reference copy that imports rollout-only
# modules. So this image packages the rollout line at an exact commit -- the same files
# deploy/hive-worker-deploy.sh installs into /opt/graeae, staged by deploy/images/build.sh under
# worker/ -- plus git and the podman client the engine launch uses. It replaces the file copy, not
# the worker; the wheel joins it when the thin poller lands.
ARG PYTHON_IMAGE=docker.io/library/python:3.12-slim
FROM ${PYTHON_IMAGE}

RUN apt-get update \
 && apt-get install -y --no-install-recommends git openssh-client ca-certificates podman-remote \
 && rm -rf /var/lib/apt/lists/*

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/opt/graeae
COPY worker/ /opt/graeae/
RUN useradd --create-home --uid 1000 hive \
 && git config --system safe.directory '*'
USER hive
WORKDIR /home/hive
ENTRYPOINT ["python3", "/opt/graeae/hive_worker.py"]
