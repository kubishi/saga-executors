FROM debian:bookworm-slim
WORKDIR /app
# The Python build Slurm's tasks use (uv-managed). The official python image needs
# ~20% more CPU cycles per hash, so cpu-mode speeds would not match Slurm's.
COPY --from=ghcr.io/astral-sh/uv:0.10.5 /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/python UV_COMPILE_BYTECODE=1
# The wl SDK imports pyzmq for its zeromq transport.
RUN uv python install --no-bin --compile-bytecode 3.12.8 \
 && uv venv --managed-python --python 3.12.8 /opt/venv \
 && uv pip install --no-cache --python /opt/venv pyzmq
ENV PATH="/opt/venv/bin:$PATH"
COPY --from=wayline sdk/python/wl ./wl
# task.py + the backend-agnostic core and the Wayline transport (stdlib + wl).
# transport_direct.py / transport_shared_fs.py are for the Slurm backend; harmless here.
COPY *.py ./
RUN python -m compileall -q /app
CMD ["python", "task.py"]