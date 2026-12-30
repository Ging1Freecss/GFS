#!/usr/bin/env python3
"""Parse and pretty-print GFS lifecycle trace: Create -> Write -> Read."""

import re
import subprocess
import sys

USE_COLOR = sys.stdout.isatty() or "--color" in sys.argv


def c(text: str, code: str) -> str:
    return f"\033[{code}m{text}\033[0m" if USE_COLOR else text


ROLE_STYLE = {
    "Master": "35;1",   # bold magenta
    "Client": "36;1",   # bold cyan
    "Chunk":  "33;1",   # bold yellow
}

EVENT_RE = re.compile(
    r"\[(Master|Client\s+[^\]]+|Chunk\s+[^\]]+)\]\s*(.*?)(?=\[(?:Master|Client\s|Chunk\s|       OK |  PASSED  |  FAILED  | RUN      )|$)"
)
STEP_RE = re.compile(r"^(Step\s+\d+(?:-\d+)?|Read):\s*(.*)$")


def short_client(label: str) -> str:
    m = re.search(r"-(\d+)$", label)
    return f"client#{m.group(1)}" if m else "client"


def detect_phase(body: str) -> str:
    if body.startswith("CreateFile"):
        return "CREATE"
    if body.startswith("Read:") or body.startswith("ReadChunk") or body.startswith("GetFileChunks"):
        return "READ"
    return "WRITE"


PHASE_TITLES = {
    "CREATE": "PHASE 1 · CREATE FILE",
    "WRITE":  "PHASE 2 · WRITE DATA (Steps 1–7: Lease → Push → Commit → Replicate)",
    "READ":   "PHASE 3 · READ DATA (Lookup → Prefetch → Stream & Verify CRC)",
}


def format_event(raw_role: str, body: str) -> str:
    body = body.strip()
    if not body:
        return ""

    if raw_role == "Master":
        role_key = "Master"
        tag = f"{'MASTER':<10}"
    elif raw_role.startswith("Client"):
        role_key = "Client"
        tag = f"{short_client(raw_role):<10}"
    else:
        role_key = "Chunk"
        cs_id = raw_role.split(maxsplit=1)[1]
        tag = f"{cs_id:<10}"

    step_label = ""
    rest = body
    sm = STEP_RE.match(body)
    if sm:
        step_label = sm.group(1)
        rest = sm.group(2).strip()

    if "ERROR=" in rest or "FAIL " in rest or "FINAL=REPLICA_FAILED" in rest:
        status_dot = c("✖", "31;1")
        rest = rest.replace("ERROR=", c("ERROR=", "31;1")).replace("FAIL ", c("FAIL ", "31;1"))
    elif "MUTATION_OK" in rest or "MASTER_OK" in rest or "(OK)" in rest:
        status_dot = c("✔", "32;1")
    elif "CACHE MISS" in rest or "queued" in rest:
        status_dot = c("▸", "34;1")
    else:
        status_dot = c("•", "90")

    rest = rest.replace(" -> ", f" {c('→', '90')} ")
    rest = rest.replace("127.0.0.1:", ":")

    step_col = c(f"{step_label:<9}", "90") if step_label else " " * 9
    role_col = c(tag, ROLE_STYLE[role_key])

    return f"  {status_dot} {step_col} │ {role_col} │ {rest}"


def main() -> int:
    args = [a for a in sys.argv[1:] if a != "--color"]

    if not sys.stdin.isatty() and not args:
        lines = sys.stdin.readlines()
        rc = 0
    else:
        binary = "/home/hp/Projects/GFS/build/tests/write_read_test"
        filt = args[0] if args else "WriteReadEndToEndTest.MultiChunkWriteAndReadRoundTrip"
        proc = subprocess.run(
            [binary, f"--gtest_filter={filt}"],
            capture_output=True,
            text=True,
        )
        lines = (proc.stdout + proc.stderr).splitlines()
        rc = proc.returncode

    bar = c("─" * 96, "90")
    print()
    print(c("╔" + "═" * 94 + "╗", "36"))
    print(c("║" + " GFS File Lifecycle Trace: Create → Write → Read ".center(94) + "║", "36;1"))
    print(c("╚" + "═" * 94 + "╝", "36"))

    event_count = 0
    current_phase = None

    for line in lines:
        line = line.rstrip("\n")

        if line.startswith("[ RUN      ]"):
            test_name = line.split("]", 1)[1].strip()
            event_count = 0
            current_phase = None
            print(f"\n{c('▶ TEST:', '1')} {c(test_name, '37;1')}")
            continue

        if line.startswith("[       OK ]"):
            timing = line.split("(", 1)[1].rstrip(")") if "(" in line else ""
            print(bar)
            print(f"  {c('✔ PASSED', '32;1')} ({timing}) — {event_count} events")
            continue

        if line.startswith("[  FAILED  ]") and "(" in line:
            timing = line.split("(", 1)[1].rstrip(")")
            print(bar)
            print(f"  {c('✖ FAILED', '31;1')} ({timing}) — {event_count} events")
            continue

        if line.startswith("[  PASSED  ]") or line.startswith("[  FAILED  ]"):
            print(f"\n{c(line, '32;1' if 'PASSED' in line else '31;1')}")
            continue

        for m in EVENT_RE.finditer(line):
            role, body = m.group(1), m.group(2).strip()
            if not body:
                continue

            phase = detect_phase(body)
            if phase != current_phase:
                current_phase = phase
                print(f"\n  {c('▌ ' + PHASE_TITLES[phase], '37;1')}")
                print(bar)
                print(f"    {c('STAGE', '90'):<18} │ {c('NODE', '90'):<19} │ {c('DETAILS', '90')}")
                print(bar)

            # Start a subtle sub-header whenever a new chunk write begins.
            if phase == "WRITE" and body.startswith("Step 1-2: Lease CACHE MISS"):
                cm = re.search(r"chunk_idx=(\d+)", body)
                if cm:
                    print(f"  {c('· write chunk ' + cm.group(1) + ' (new lease)', '90')}")
            elif phase == "WRITE" and body.startswith("Step 3: PushData") and role.startswith("Client"):
                cm = re.search(r"chunk_idx=(\d+)", body)
                bm = re.search(r"bytes=(\d+)", body)
                if cm and bm:
                    print(f"  {c(f'· push & commit chunk {cm.group(1)} ({bm.group(1)} bytes)', '90')}")

            formatted = format_event(role, body)
            if formatted:
                print(formatted)
                event_count += 1

    print()
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
