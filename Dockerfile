FROM eclipse-temurin:25-jdk

ARG APT_MIRROR=https://mirrors.aliyun.com/ubuntu
ARG MAELSTROM_VERSION=0.2.4
ARG MAELSTROM_SHA256=301ec71d6b12af0d765edb413f5cf5aa1046b5609bd4e31376a0b549548e5799

ENV HOME=/home/ubuntu \
    GRADLE_USER_HOME=/home/ubuntu/.gradle \
    LANG=C.UTF-8

RUN set -eux; \
    sed -i \
        -e "s|http://archive.ubuntu.com/ubuntu/|${APT_MIRROR}/|g" \
        -e "s|http://security.ubuntu.com/ubuntu/|${APT_MIRROR}/|g" \
        /etc/apt/sources.list.d/ubuntu.sources; \
    apt-get update; \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        bzip2 ca-certificates curl git graphviz gnuplot-nox python3 util-linux; \
    rm -rf /var/lib/apt/lists/*; \
    mkdir -p /workspace; \
    chown ubuntu:ubuntu /workspace

USER ubuntu

RUN set -eux; \
    mkdir -p "$HOME/tools" "$GRADLE_USER_HOME"; \
    curl -fsSL --retry 3 --connect-timeout 20 \
        "https://github.com/jepsen-io/maelstrom/releases/download/v${MAELSTROM_VERSION}/maelstrom.tar.bz2" \
        -o /tmp/maelstrom.tar.bz2; \
    echo "${MAELSTROM_SHA256}  /tmp/maelstrom.tar.bz2" | sha256sum -c -; \
    tar -xjf /tmp/maelstrom.tar.bz2 -C "$HOME/tools"; \
    mv "$HOME/tools/maelstrom" "$HOME/tools/maelstrom-${MAELSTROM_VERSION}"; \
    chmod +x "$HOME/tools/maelstrom-${MAELSTROM_VERSION}/maelstrom"; \
    rm /tmp/maelstrom.tar.bz2; \
    test -f "$HOME/tools/maelstrom-${MAELSTROM_VERSION}/lib/maelstrom.jar"

WORKDIR /workspace
