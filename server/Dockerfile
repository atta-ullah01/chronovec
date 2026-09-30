FROM python:3.13-slim-bookworm

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    cmake \
    ninja-build \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY server/requirements.txt /app/server/requirements.txt
RUN pip install --no-cache-dir -r /app/server/requirements.txt pybind11

COPY CMakeLists.txt /app/
COPY core /app/core
COPY exec /app/exec
COPY bindings /app/bindings
COPY python /app/python
COPY server /app/server

RUN PYBIND_DIR=$(python3 -m pybind11 --cmakedir) && \
    cmake -B /app/build -G Ninja \
      -DCMAKE_BUILD_TYPE=Release \
      -DCHRONOVEC_BUILD_TESTS=OFF \
      -DCHRONOVEC_BUILD_PYTHON=ON \
      -Dpybind11_DIR="$PYBIND_DIR" && \
    cmake --build /app/build

ENV PYTHONPATH=/app/python:/app
ENV CHRONOVEC_DATA_DIR=/data/chronovec_db

EXPOSE 8000
CMD ["uvicorn", "server.app:app", "--host", "0.0.0.0", "--port", "8000"]
