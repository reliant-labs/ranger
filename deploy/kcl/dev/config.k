# Per-environment app config VALUES (user-owned — edit here).
# The typed AppConfig schema + projection are generated from
# proto/ranger/config/v1/config.proto; this instance supplies the per-env values
# they project. Only fields this env pins are set — every other field
# inherits its AppConfig schema default.

import config_gen

app_config: config_gen.AppConfig = {
    auto_migrate = True
    environment = "development"
    # Payload caps. Requests stay at forge's 4 MiB (a heartbeat's load
    # report is capped at 100k slices, well under it). Responses stay at
    # 4 MiB for every service except assignments, whose own cap is
    # ranger.assignments_send_max_bytes; the assigner never publishes an
    # assignment above ranger.max_assignment_bytes, which is below it.
    read_max_bytes = 4194304
    send_max_bytes = 4194304
    ranger = {
        assignments_send_max_bytes = 67108864
        max_assignment_bytes = 33554432
    }
}
