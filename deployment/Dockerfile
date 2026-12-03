# The exported release context includes this file, release.json, exact source
# archives, and an administrator-prefetched wheelhouse (empty for core).
ARG PLATFORM_BASE
FROM ${PLATFORM_BASE}
ARG PLATFORM_BASE
ARG PLATFORM
ARG FLAVOUR
ARG SERVICE_USER
USER root
COPY release.json flavours.json /opt/dsimaging-release/
COPY dsImaging_0.7.0.tar.gz dsImagingClient_0.7.0.tar.gz /opt/dsimaging-release/
COPY install-flavour.R /opt/dsimaging-release/
COPY wheelhouse/ /opt/dsimaging-wheelhouse/
# The pinned platform base supplies R, the selected R dependency closure and,
# for compute flavours, CPython 3.11 plus build tools. No mutable CRAN/pip lookup.
RUN SERVICE_USER="$SERVICE_USER" PLATFORM_BASE="$PLATFORM_BASE" PLATFORM="$PLATFORM" FLAVOUR="$FLAVOUR" \
    Rscript --vanilla /opt/dsimaging-release/install-flavour.R
# Preserve the base image entry point and explicitly restore its service user.
USER ${SERVICE_USER}
