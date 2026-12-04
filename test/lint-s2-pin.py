"""Check the default S2 release for Nextflow S3 directory marker support."""

import os
import re
import runpy
from pathlib import Path

MINIMUM_S2_VERSION = (0, 33, 0)


def main() -> None:
    os.environ.pop("S2_COMMIT", None)
    harness = Path(__file__).with_name("test-runner.py")
    pin = runpy.run_path(str(harness))["DEFAULTS"]["s2_commit"]
    match = re.fullmatch(r"v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)", pin)
    if match and tuple(map(int, match.groups())) >= MINIMUM_S2_VERSION:
        return

    minimum = ".".join(map(str, MINIMUM_S2_VERSION))
    raise SystemExit(
        f"{harness.name} defaults to S2 {pin!r}. Set DEFAULTS['s2_commit'] "
        f"to a stable release tag at v{minimum} or newer for Nextflow S3 directory markers."
    )


if __name__ == "__main__":
    main()
