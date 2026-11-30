#!/bin/sh
# Tidy every component module, then regenerate the distribution sources with
# the Collector Builder.
#
# The root go.mod and go.sum are generated from otelcol-builder.yaml and the
# component modules (through replace directives). A dependency update in one
# module therefore also changes the modules that replace it and the root files.
set -eu
cd "$(dirname "$0")/.."
ocb_version=$(sed -n 's/^OCB_VERSION := //p' Makefile)
GOTOOLCHAIN=$(sed -n 's/^export GOTOOLCHAIN := //p' Makefile)
export GOTOOLCHAIN
# internal/weather comes first because the weather receivers replace it.
for module in internal/weather receiver/discordreceiver receiver/slackreceiver receiver/switchbotreceiver receiver/smartheimreceiver receiver/openmeteoreceiver receiver/jmareceiver exporter/discordexporter exporter/slackexporter exporter/s3tablesexporter; do
  printf 'Tidying %s\n' "$module"
  (cd "$module" && go mod tidy)
done
go run "go.opentelemetry.io/collector/cmd/builder@$ocb_version" --config=otelcol-builder.yaml --skip-compilation
