# Fluentd with the MongoDB output, which the official image does not have.
# The configuration and the filter of this repository are mounted by docker-compose.yml, so a
# change to them needs a restart of the container, not a build.
#
# The base image is pinned by digest and updated by Dependabot, as in the Dockerfile of the services.
FROM fluent/fluentd:v1.20.1-1.4@sha256:9b5317e0a14d21807a187a5385ed992ae51f5376f45a6d28e7f088a9b8c947be

USER root

# The plugin brings the MongoDB driver, which has a part in C: the compiler is only here to build it
RUN apt-get update \
 && apt-get install -y --no-install-recommends gcc g++ libc-dev make \
 && gem install --no-document fluent-plugin-mongo:1.6.3 \
 && apt-get purge -y --auto-remove gcc g++ libc-dev make \
 && rm -rf /var/lib/apt/lists/* "$(ruby -e 'puts Gem.dir')"/cache/*.gem

USER fluent
