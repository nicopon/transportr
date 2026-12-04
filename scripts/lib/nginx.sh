#!/bin/bash
# scripts/lib/nginx.sh - nginx in a container, in front of a single hub
#
# This library provides functions to start and stop that nginx:
# - start_nginx
# - stop_nginx
#
# The configuration is the bare minimum for a reverse proxy: scripts/nginx/default.conf.template
# sets nothing but a listener and a proxy_pass, so every other behaviour is the stock one. That is
# the point: it is what a deployment gets before anyone tunes the proxy.
#
# The container reaches the hub on the host's loopback interface through host.docker.internal. Docker
# maps host-gateway to the host. Rootless podman's network (pasta) gives the container the host's own
# default gateway instead, where nothing answers for the hub, so under podman pasta carries an address
# of the script's to the host's loopback.

NGINX_PORT=${NGINX_PORT:-8088}
NGINX_CONTAINER=""
# Fully qualified: podman, standing in for docker, refuses a short name it cannot resolve to one registry.
NGINX_IMAGE=${NGINX_IMAGE:-docker.io/library/nginx:1.31.7-alpine}
NGINX_TEMPLATE=${NGINX_TEMPLATE:-default.conf.template}
PODMAN_HOST_LOOPBACK=169.254.1.1

# Start nginx and send the clients through it
start_nginx() {
    if ! docker_available; then
        log_error "A container runtime is required for this scenario, and no Docker daemon answers."
        return 1
    fi

    log_step "Starting $NGINX_IMAGE on port $NGINX_PORT..."
    local name="transportr-bench-nginx-$NGINX_PORT"
    docker rm -f "$name" >/dev/null 2>&1 || true
    ensure_port_free "$NGINX_PORT" || return 1

    local conf="$OUTPUT_DIR/nginx.conf"
    sed "s/\${HUB_PORT}/$HUB_PORT/" "$SCRIPT_DIR/nginx/$NGINX_TEMPLATE" > "$conf"
    local conf_dir
    conf_dir="$(cd "$(dirname "$conf")" && pwd)"

    local reach_host=(--add-host host.docker.internal:host-gateway)
    if docker --version 2>/dev/null | grep -q podman; then
        reach_host=(--network "pasta:--map-host-loopback,$PODMAN_HOST_LOOPBACK"
                    --add-host "host.docker.internal:$PODMAN_HOST_LOOPBACK")
    fi

    NGINX_CONTAINER="$name"
    if ! docker run -d --rm --name "$name" -p "${NGINX_PORT}:80" "${reach_host[@]}" \
            -v "$conf_dir/nginx.conf:/etc/nginx/nginx.conf:ro" "$NGINX_IMAGE" > "$OUTPUT_DIR/nginx-start.log" 2>&1; then
        log_error "Failed to start the $NGINX_IMAGE container. See $OUTPUT_DIR/nginx-start.log."
        NGINX_CONTAINER=""
        return 1
    fi

    # 127.0.0.1 rather than localhost, which resolves to ::1 first: rootless podman publishes the
    # port on IPv4 only.
    wait_for_url "http://127.0.0.1:$NGINX_PORT/health" "nginx" || return 1
    log_info "nginx started in container $NGINX_CONTAINER"

    export HUB_URL="http://127.0.0.1:$NGINX_PORT"
    export Sender__HubUrl="$HUB_URL"
    export Receiver__HubUrl="$HUB_URL"
    log_info "Through nginx (port $NGINX_PORT)"
}

# Stop nginx, keeping what it logged
stop_nginx() {
    if [ -n "$NGINX_CONTAINER" ]; then
        docker logs "$NGINX_CONTAINER" > "$OUTPUT_DIR/nginx.log" 2>&1 || true
        docker rm -f "$NGINX_CONTAINER" >/dev/null 2>&1 || true
        NGINX_CONTAINER=""
    fi
}
