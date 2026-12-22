#!/usr/bin/env python3
#  Copyright 2022-2026 Crown Copyright
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

"""
Reports which remote repositories Maven downloaded files from since a marker file was created.

Used in GitHub Actions to monitor how often builds fall back from Google's mirror to Maven Central,
which rate limits GitHub-hosted runners. See .github/config/maven-settings.xml.

Writes to the job summary in GitHub Actions, and adds a warning if anything was downloaded from Maven Central.
"""

import argparse
import os
import re
import sys
from collections import Counter
from pathlib import Path

MAX_LISTED = 50


def find_downloads(local_repo: Path, since: float) -> list[tuple[str, str]]:
    """
    Finds files Maven downloaded into a local repository since a time, as (repository ID, path) pairs.

    We find these by their .sha1 checksum files, which Maven creates when it downloads a file. We can't use the
    downloaded files themselves, because Maven sets their modification time from the server. Files restored from
    the GitHub Actions cache keep their original times, so they're older than the marker.
    """
    downloads = []
    for checksum in local_repo.rglob("*.sha1"):
        if checksum.stat().st_mtime > since:
            file = checksum.with_suffix("")
            repo = downloaded_from(file)
            if repo:
                downloads.append((repo, str(file.relative_to(local_repo))))
    return downloads


def downloaded_from(file: Path) -> str | None:
    """
    Finds the ID of the remote repository a file was downloaded from, or None if it was not downloaded.

    Maven records this in a _remote.repositories file in the same directory, with lines like "<file name>><id>=".
    Maven 3.10 adds a hash of the repository URL to the ID, e.g. "central-<40 hex digits>", so we remove it.
    """
    record = file.parent / "_remote.repositories"
    if not record.exists():
        return None
    for line in record.read_text().splitlines():
        name, _, repo = line.partition(">")
        if name == file.name:
            return re.sub(r"-[0-9a-f]{40}$", "", repo.removesuffix("=")) or None
    return None


def write_summary(downloads: list[tuple[str, str]], central_files: list[str], out):
    print("### Maven downloads\n", file=out)
    if not downloads:
        print("No files downloaded.", file=out)
    else:
        print("| Repository | Files |", file=out)
        print("| --- | --- |", file=out)
        for repo, count in sorted(Counter(repo for repo, _ in downloads).items()):
            print(f"| {repo} | {count} |", file=out)

    if central_files:
        print("\nDownloaded from Maven Central:\n", file=out)
        print("```", file=out)
        for path in central_files[:MAX_LISTED]:
            print(path, file=out)
        if len(central_files) > MAX_LISTED:
            print(f"... and {len(central_files) - MAX_LISTED} more", file=out)
        print("```", file=out)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("marker", type=Path, help="file created before Maven ran")
    parser.add_argument("local_repos", type=Path, nargs="+", metavar="local_repo", help="Maven local repository")
    args = parser.parse_args()

    if not args.marker.is_file():
        parser.error(f"marker file not found: {args.marker}")
    since = args.marker.stat().st_mtime
    downloads = []
    for local_repo in args.local_repos:
        if local_repo.is_dir():
            downloads += find_downloads(local_repo, since)
    downloads.sort()
    central_files = [path for repo, path in downloads if repo == "central"]

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        with open(summary_path, "a") as out:
            write_summary(downloads, central_files, out)
    else:
        write_summary(downloads, central_files, sys.stdout)

    if central_files:
        print(f"::warning title=Maven Central fallback::Downloaded {len(central_files)} files from Maven Central instead of Google's mirror. See the job summary.")


if __name__ == "__main__":
    main()
