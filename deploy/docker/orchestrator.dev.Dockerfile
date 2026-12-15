# Dev image only: Tilt syncs a locally compiled binary into it.
# alpine (not distroless) because Tilt's restart wrapper needs a shell.
FROM alpine:3.24
# The same uid as the production image (distroless nonroot); a live update syncs the binary as this user.
RUN adduser -D -H -u 65532 nonroot
WORKDIR /app
COPY --chown=65532:65532 .build/orchestrator /app/orchestrator
RUN chown 65532:65532 /app
USER 65532:65532
ENTRYPOINT ["/app/orchestrator", "serve"]
