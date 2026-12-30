#!/usr/bin/env python3
"""CLI entry point for the LibreChat Admin Insights capture pipeline."""

from __future__ import annotations

import logging
import sys
from typing import Sequence

from librechat_capture.config import (
    ConfigError,
    log_config,
    parse_capture_args,
    redact_text,
)


def main(argv: Sequence[str] | None = None) -> int:
    # Parse and validate capture configuration before importing/starting Beam or
    # opening any MongoDB connection. --help exits here with status 0.
    try:
        config, beam_args = parse_capture_args(argv)
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    log = logging.getLogger("librechat_capture")
    log_config(config, logger=log)

    try:
        from apache_beam.options.pipeline_options import PipelineOptions

        from librechat_capture.pipeline import run_capture

        pipeline_options = PipelineOptions(beam_args)
        run_dir = run_capture(config, pipeline_options=pipeline_options)
    except ConfigError as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:  # noqa: BLE001 - report sanitized failure and exit non-zero
        message = redact_text(str(exc), secret=config.hash_secret, uri=config.mongo_uri)
        log.error("Capture failed: %s", message)
        return 1

    log.info("Capture published to %s", run_dir)
    return 0


if __name__ == "__main__":
    sys.exit(main())
