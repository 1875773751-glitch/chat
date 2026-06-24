FROM ubuntu:22.04
ENV DEBIAN_FRONTEND=noninteractive

# Install build dependencies
RUN apt-get update && apt-get install -y \
    build-essential cmake git pkg-config wget ca-certificates \
    libmysqlclient-dev libhiredis-dev librdkafka-dev libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# Build and install muduo (required by the project)
RUN git clone https://github.com/chenshuo/muduo.git /opt/muduo \
    && cd /opt/muduo && mkdir -p build && cd build \
    && cmake .. -DCMAKE_BUILD_TYPE=Release \
    && make -j$(nproc) \
    && make install

WORKDIR /app
# Copy project sources
COPY . /app

# Build the project
RUN mkdir -p build && cd build && cmake .. && make -j$(nproc)

# Default command: run ChatServer (args must be provided in docker-compose or docker run)
CMD ["/bin/bash"]
