#!/usr/bin/env python3
"""Break the server on purpose, one defect at a time, and check the harness
notices. A test that has never been seen to fail is not evidence.

Each mutation is a textual substitution in toxi-core/src plus the list of
tests that must fail because of it, and often one that must still pass, so
a mutation that simply breaks everything does not count as caught.

toxi-core is a shared tree. While a defect is applied, anyone else building
it gets the defect, so this refuses to start when another cargo or
benchmark process is running, and it writes the originals to .restore/
before touching anything, so a run that is killed can still be undone.
Originals are put back byte for byte: never `git checkout`, which would
throw away the uncommitted work of whoever else is in the file.

  ./verify-broken.py            run them all
  ./verify-broken.py batching   run one by name
  ./verify-broken.py --restore  undo a run that was killed
  ./verify-broken.py --force    start anyway, the tree is yours
"""

import subprocess
import sys
import os

HERE = os.path.dirname(os.path.abspath(__file__))
CORE = os.path.join(HERE, "..")
IO = "src/server/h1/io.rs"
MOD = "src/server/h1/mod.rs"
PARSE = "src/server/h1/parse.rs"

# name -> (file, old, new, [tests that must fail], [tests that must still pass])
MUTATIONS = {
    # Write batching: dropped from the 4.0.0 release, since no arena profile
    # pipelines, but this is the defect the deadlock tests exist for and it
    # is the one most likely to come back.
    "batching": (
        IO,
        [
            ("    out.clear();\n",
             "    if out.len() >= 64 * 1024 {\n        out.clear();\n    }\n"),
            ("    socket.write_all(out).await?;\n    socket.flush().await\n",
             "    if out.len() >= 64 * 1024 || !keep_alive {\n"
             "        socket.write_all(out).await?;\n"
             "        out.clear();\n"
             "        return socket.flush().await;\n"
             "    }\n    Ok(())\n"),
        ],
        ["deadlock::a_single_get_is_answered_without_any_further_input",
         "deadlock::a_head_response_is_flushed",
         "deadlock::a_client_error_response_is_flushed",
         "deadlock::a_204_is_flushed",
         "deadlock::each_keep_alive_round_trip_completes_on_its_own",
         "deadlock::a_half_sent_follow_up_does_not_hold_the_first_response",
         "deadlock::a_chunked_upload_gets_its_response_after_the_last_chunk",
         "pipeline::eight_small_pipelined_requests",
         "pipeline::sixty_four_small_pipelined_requests"],
        ["deadlock::a_connection_close_response_is_flushed_before_the_close"],
    ),
    # batching with no cap at all
    "unbounded-batching": (
        IO,
        [
            ("    out.clear();\n", "    if !keep_alive {\n        out.clear();\n    }\n"),
            ("    socket.write_all(out).await?;\n    socket.flush().await\n",
             "    if !keep_alive {\n"
             "        socket.write_all(out).await?;\n"
             "        out.clear();\n"
             "        return socket.flush().await;\n"
             "    }\n    Ok(())\n"),
        ],
        ["memory::a_silent_pipelining_client_cannot_grow_the_server",
         "deadlock::a_single_get_is_answered_without_any_further_input"],
        [],
    ),
    # a hand rolled write loop that forgets the remainder
    "short-write": (
        IO,
        [("    socket.write_all(out).await?;\n    socket.flush().await\n",
          "    let n = out.len().min(1024);\n"
          "    let _ = socket.write(&out[..n]).await?;\n    socket.flush().await\n")],
        ["slowreader::a_slow_reader_still_gets_every_byte",
         "slowreader::pipelined_responses_survive_a_narrow_window",
         "deadlock::a_large_single_response_is_fully_flushed"],
        [],
    ),
    # the bug that shipped once: parse HTTP/1.1 before looking for the preface
    # the preface check removed altogether: the connection is parsed as
    # HTTP/1.1 and answered with a 400 where a SETTINGS frame belongs
    "h2-preface-last": (
        MOD,
        [("            if io::looks_like_h2(&read) {",
          "            if false && io::looks_like_h2(&read) {")],
        ["headers::an_auto_listener_answers_the_preface_with_a_settings_frame",
         "headers::the_h2_preface_is_never_answered_with_an_http_1_1_error"],
        ["deadlock::a_single_get_is_answered_without_any_further_input"],
    ),
    # The bug that was fixed on 2026-12-20: hand the connection to hyper as
    # soon as four bytes match, before the whole 24 byte preface has
    # arrived. hyper only recognises the preface entire, so a client that
    # writes it in pieces is answered as HTTP/1.1. This is the regression
    # most worth guarding, because one write of all 24 bytes still works and
    # that is the only case a load generator produces.
    "h2-preface-short-handover": (
        MOD,
        [("            if io::looks_like_h2(&read) {\n"
          "                // a prefix is neither h2 yet nor HTTP/1.1, so do not parse it\n"
          "                if read.len() >= io::H2_PREFACE_LEN {\n"
          "                    return Ok(Outcome::NotOurProtocol(read));\n"
          "                }\n"
          "            } else {",
          "            if io::looks_like_h2(&read) && read.len() >= 4 {\n"
          "                return Ok(Outcome::NotOurProtocol(read));\n"
          "            } else {")],
        ["headers::a_preface_split_across_packets_is_still_recognised"],
        ["headers::an_auto_listener_answers_the_preface_with_a_settings_frame"],
    ),
    # chunk-size parsed with from_str_radix, which takes a leading +
    "loose-chunk-size": (
        IO,
        [("fn chunk_size(text: &[u8]) -> Option<usize> {\n    if text.is_empty() {\n        return None;\n    }\n",
          "fn chunk_size(text: &[u8]) -> Option<usize> {\n"
          "    let loose = String::from_utf8_lossy(text).trim().to_string();\n"
          "    return usize::from_str_radix(&loose, 16).ok();\n"
          "    #[allow(unreachable_code)]\n"
          "    if text.is_empty() {\n        return None;\n    }\n")],
        ["smuggling::a_chunk_size_that_is_not_plain_hex_is_refused"],
        ["smuggling::a_chunk_size_with_leading_zeros_is_served"],
    ),
    # Content-Length and Transfer-Encoding together, pick one and carry on
    "cl-te": (
        PARSE,
        [("    if has_te && first_len.is_some() {",
          "    if false && has_te && first_len.is_some() {")],
        ["smuggling::content_length_with_transfer_encoding_is_refused",
         "smuggling::a_zero_content_length_beside_transfer_encoding_is_still_refused",
         "deadlock::a_smuggling_refusal_is_flushed"],
        [],
    ),
    "duplicate-host": (
        PARSE,
        [("    if hosts > 1 || (hosts == 0 && version == Version::HTTP_11 && authority.is_none()) {",
          "    if hosts == 0 && version == Version::HTTP_11 && authority.is_none() {")],
        ["headers::two_host_headers_are_refused",
         "deadlock::a_refused_request_is_flushed"],
        ["headers::a_missing_host_on_http_1_1_is_refused"],
    ),
    "unbounded-trailers": (
        IO,
        [("                trailer_bytes = trailer_bytes.saturating_add(end + 2);\n"
          "                if trailer_bytes > MAX_TRAILERS {\n"
          "                    return Err(BodyError::Malformed);\n"
          "                }\n",
          "                trailer_bytes = trailer_bytes.saturating_add(end + 2);\n"
          "                let _ = trailer_bytes;\n"),
         ("                    if buf.len() > MAX_TRAILERS {",
          "                    if false {")],
        ["smuggling::trailers_past_the_budget_are_refused"],
        ["smuggling::a_request_hidden_in_the_trailers_is_not_served"],
    ),
    # trust whatever Content-Length the handler set
    "trust-handler-length": (
        IO,
        [("        if name == http::header::CONTENT_LENGTH {\n"
          "            if !head_only {\n                continue;\n            }\n"
          "            saw_length = true;\n        }\n",
          "        if name == http::header::CONTENT_LENGTH {\n            saw_length = true;\n        }\n")],
        ["pipeline::a_handler_that_lies_about_content_length_cannot_shift_the_framing"],
        [],
    ),
    "no-body-limit": (
        MOD,
        [("            if max_body > 0 && len > max_body {",
          "            if false && len > max_body {"),
         (IO, "            if limit > 0 && len > limit {\n                return Err(BodyError::TooLarge);",
          "            if false {\n                return Err(BodyError::TooLarge);")],
        ["limits::a_body_past_the_limit_is_refused_with_413",
         "limits::an_oversized_upload_is_refused_before_100_continue",
         "deadlock::a_413_is_flushed"],
        [],
    ),
    # drop the 100-continue write, which is the interlock a client waits on
    "no-100-continue": (
        MOD,
        [("        if parsed.expects_continue {",
          "        if false && parsed.expects_continue {")],
        ["deadlock::a_100_continue_reaches_the_client_before_the_body_is_sent"],
        [],
    ),
}


def run(cmd, **kw):
    return subprocess.run(cmd, cwd=CORE, shell=True, capture_output=True, text=True, **kw)


# toxi-core is a shared tree with other agents editing it live, so the
# original is kept in memory and written back byte for byte. Never
# `git checkout`: that would throw away whatever landed next door.
BACKUPS = {}
# Backups also go to disk. A run that is killed between applying a defect
# and restoring it would otherwise leave broken code in a tree two other
# agents are working in, and the originals would die with the process.
SPOOL = os.path.join(HERE, ".restore")


def _spool_path(path):
    return os.path.join(SPOOL, path.replace("/", "__"))


def remember(path, text):
    BACKUPS[path] = text
    os.makedirs(SPOOL, exist_ok=True)
    with open(_spool_path(path), "w") as f:
        f.write(text)


def restore():
    """Put every touched file back byte for byte, from disk if need be."""
    pending = dict(BACKUPS)
    if os.path.isdir(SPOOL):
        for spooled in os.listdir(SPOOL):
            pending.setdefault(spooled.replace("__", "/"),
                               open(os.path.join(SPOOL, spooled)).read())
    for path, text in pending.items():
        full = os.path.join(CORE, path)
        if os.path.exists(full):
            with open(full) as f:
                if f.read() == text:
                    os.path.exists(_spool_path(path)) and os.remove(_spool_path(path))
                    continue
        with open(full, "w") as f:
            f.write(text)
        if os.path.exists(_spool_path(path)):
            os.remove(_spool_path(path))
    BACKUPS.clear()


def apply_mutation(default_path, edits):
    """Each edit is (old, new) in the mutation's own file, or
    (file, old, new) when a defect has to be removed from two places."""
    for edit in edits:
        path, old, new = edit if len(edit) == 3 else (default_path,) + edit
        full = os.path.join(CORE, path)
        with open(full) as f:
            text = f.read()
        if path not in BACKUPS:
            remember(path, text)
        if old not in text:
            raise SystemExit(f"anchor not found in {path}:\n{old!r}")
        with open(full, "w") as f:
            f.write(text.replace(old, new, 1))


def test_outcome(names):
    """Run the named tests, return the set that passed."""
    if not names:
        return set()
    filters = " ".join(names)
    out = run(f"cargo test --test battletest -- --test-threads=2 --exact {filters}")
    blob = out.stdout + out.stderr
    # A build that fell over produces no "... ok" lines, which would read as
    # every test failing and score the mutation as caught. Demand proof the
    # suite actually ran.
    if "test result:" not in blob:
        raise RuntimeError("the test binary did not run:\n" + blob[-800:])
    passed = set()
    for line in blob.splitlines():
        if line.startswith("test ") and line.endswith(" ... ok"):
            passed.add(line[len("test "):-len(" ... ok")])
    return passed


def busy_neighbours():
    """Anyone whose work could see the defect this is about to apply.

    toxi-core is shared with other agents. While a defect is applied here
    their build picks it up, and a throughput run against a server built
    from mutated source produces numbers that are worse than meaningless,
    because they look plausible. Refuse to start.

    Only work that can actually reach this crate counts: a cargo process
    whose working directory is inside it, or one naming it on the command
    line, or any load generator at all, since a benchmark is the case where
    a wrong number does the most damage. A cargo build of some unrelated
    crate is not a reason to stop.
    """
    out = subprocess.run(["pgrep", "-a", "cargo|oha|wrk|h2load|smoke"],
                         capture_output=True, text=True).stdout
    core = os.path.realpath(CORE)
    mine = os.getpid()
    busy = []
    for line in out.splitlines():
        if not line.strip():
            continue
        pid, _, cmd = line.partition(" ")
        try:
            if int(pid) == mine:
                continue
        except ValueError:
            continue
        if "verify-broken" in cmd:
            continue
        # a load generator anywhere is always worth stopping for
        if any(tool in cmd for tool in ("oha", "wrk", "h2load", "smoke")):
            busy.append(line)
            continue
        if core in cmd:
            busy.append(line)
            continue
        try:
            cwd = os.path.realpath(os.readlink(f"/proc/{pid}/cwd"))
        except OSError:
            continue
        if cwd == core or cwd.startswith(core + os.sep):
            busy.append(line)
    return busy


def main():
    # A previous run may have been killed mid-mutation.
    restore()
    if "--force" in sys.argv:
        sys.argv.remove("--force")
    else:
        busy = busy_neighbours()
        if busy:
            print("another build or benchmark is running on this tree:")
            for line in busy[:4]:
                print("  " + line[:120])
            print("\nMutating the source now would corrupt their results.")
            print("Wait, or pass --force if you know the tree is yours.")
            return 2
    wanted = sys.argv[1:] or list(MUTATIONS)
    if wanted == ["--restore"]:
        print("restored")
        return 0
    env = os.environ.copy()
    env["CARGO_INCREMENTAL"] = "0"
    os.environ.update(env)

    results = []
    try:
        for name in wanted:
            path, edits, must_fail, must_pass = MUTATIONS[name]
            restore()
            apply_mutation(path, edits)
            build = run("cargo build --tests")
            if build.returncode != 0:
                results.append((name, "BUILD FAILED", build.stderr[-600:]))
                continue

            try:
                passed = test_outcome(must_fail + must_pass)
            except RuntimeError as e:
                results.append((name, "TESTS DID NOT RUN", str(e)[-600:]))
                print(f"{name}: tests did not run", flush=True)
                continue
            still_passing = [t for t in must_fail if t in passed]
            broke_control = [t for t in must_pass if t not in passed]

            if still_passing:
                verdict = "NOT CAUGHT: " + ", ".join(still_passing)
            elif broke_control:
                verdict = "control test also failed: " + ", ".join(broke_control)
            else:
                verdict = f"caught ({len(must_fail)} tests failed as expected)"
            results.append((name, verdict, ""))
            print(f"{name}: {verdict}", flush=True)
    finally:
        restore()

    print("\n--- summary ---")
    bad = 0
    for name, verdict, extra in results:
        print(f"{name:24} {verdict}")
        if extra:
            print(extra)
        if not verdict.startswith("caught"):
            bad += 1
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
