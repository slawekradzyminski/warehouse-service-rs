# syntax=docker/dockerfile:1
# Keep the Rust version in step with rust-toolchain.toml, and the Debian
# release (trixie = 13) in step with the distroless runtime image below.
FROM rust:1.100-trixie AS chef
# cargo-chef splits the build in two: the dependencies are compiled from a recipe
# that only changes with Cargo.toml and Cargo.lock, so a code change reuses that
# layer and recompiles only this crate.
RUN cargo install cargo-chef --locked --version 0.1.78
WORKDIR /app

FROM chef AS planner
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS build
COPY --from=planner /app/recipe.json recipe.json
RUN cargo chef cook --release --locked --recipe-path recipe.json
COPY Cargo.toml Cargo.lock ./
COPY migrations ./migrations
COPY openapi.json ./
COPY src ./src
RUN cargo build --release --locked
# The stack's Compose healthchecks run `bash -ec 'exec 3<>/dev/tcp/127.0.0.1/4003 ...'`
# inside the container, so the runtime image carries bash and its one library beyond libc.
# Debian (and distroless) merge /lib into /usr/lib, so the library goes under /usr/lib.
RUN set -eu; \
    tinfo="$(ldd /usr/bin/bash | awk '/libtinfo/ { print $3 }')"; \
    target="/runtime$(dirname "$(readlink -f "$tinfo")")"; \
    mkdir -p /runtime/usr/bin "$target"; \
    cp /usr/bin/bash /runtime/usr/bin/bash; \
    cp -L "$tinfo" "$target/$(basename "$tinfo")"

FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /runtime/ /
COPY --from=build /app/target/release/warehouse-service-rs /warehouse-service-rs
EXPOSE 4003
# The image's own healthcheck needs no shell: the binary probes /actuator/health/readiness.
# Compose's bash probe above keeps working until the stack switches to it.
HEALTHCHECK --interval=10s --timeout=5s --start-period=10s --retries=6 \
    CMD ["/warehouse-service-rs", "healthcheck"]
ENTRYPOINT ["/warehouse-service-rs"]
