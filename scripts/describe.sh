#!/usr/bin/env bash
source "$(dirname "$0")/lib.sh"
say "kafka-topics --describe ($(running_broker))"
kcli kafka-topics.sh --describe --topic events
kcli kafka-topics.sh --describe --topic events.dlt
say "kafka-consumer-groups --describe --group events-processor"
kcli kafka-consumer-groups.sh --describe --group events-processor || true
