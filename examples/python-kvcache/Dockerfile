# The example's Python programs (server.py, client.py) and the ranger-adapter
# client they use. Build context is the repository root (see docker-compose.yml).
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
COPY clients/python /src/clients/python
RUN pip install '/src/clients/python[fast]' && rm -rf /src
WORKDIR /app
COPY examples/python-kvcache/server.py examples/python-kvcache/client.py ./
# The adapter's socket lives in a volume shared with its sidecar; both
# containers run as this uid so the 0660 socket is reachable by both.
RUN mkdir -p /run/ranger && chown 65532:65532 /run/ranger
USER 65532:65532
ENTRYPOINT ["python"]
CMD ["server.py"]
