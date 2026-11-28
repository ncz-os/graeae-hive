# hive-engine: the deterministic review/delivery engine (hive.engine), one container per job
# (PRODUCT-RELEASE-PLAN-20261111 2.3; REVIEW-ENGINE-20261110). Built by deploy/images/build.sh from the
# staged context: wheel/ holds the one wheel every image installs.
#
# The engine is stdlib only, so the wheel goes in with --no-deps: the image carries python3, git, ssh
# and the hive package. The worker runs it rootless with the job workspace at /work, the host key
# read-only at /run/hive-engine/host.key and the host network (hive/engine/container.py).
ARG PYTHON_IMAGE=docker.io/library/python:3.12-slim
FROM ${PYTHON_IMAGE}

RUN apt-get update \
 && apt-get install -y --no-install-recommends git openssh-client ca-certificates \
 && rm -rf /var/lib/apt/lists/*

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
COPY wheel/ /tmp/wheel/
RUN pip install --no-cache-dir --no-deps /tmp/wheel/*.whl && rm -rf /tmp/wheel

RUN useradd --create-home --uid 1000 engine \
 && git config --system safe.directory '*'
# safe.directory: the container sees only the one job workspace it is handed (bind-mounted, owner = the
# worker uid via --userns=keep-id, which may differ from the image user); git must not refuse it.
USER engine
WORKDIR /work
ENTRYPOINT ["python3", "-m", "hive.engine"]
CMD ["selftest"]
