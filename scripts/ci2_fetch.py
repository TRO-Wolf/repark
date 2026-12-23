import concurrent.futures
import json
import os
import sys
import time
import urllib.error
import urllib.request
import zipfile

TOKEN = os.environ["GH_TOKEN"]
REPO = os.environ["GITHUB_REPOSITORY"]
RUN = os.environ.get("SOURCE_RUN") or os.environ["GITHUB_RUN_ID"]


def _api(path):
    request = urllib.request.Request(
        f"https://api.github.com/repos/{REPO}/{path}",
        headers={"Authorization": f"Bearer {TOKEN}", "Accept": "application/vnd.github+json"},
    )
    with urllib.request.urlopen(request) as response:
        return json.load(response)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def _blob_url(artifact):
    request = urllib.request.Request(
        f"https://api.github.com/repos/{REPO}/actions/artifacts/{artifact}/zip",
        headers={"Authorization": f"Bearer {TOKEN}"},
    )
    try:
        urllib.request.build_opener(_NoRedirect).open(request)
    except urllib.error.HTTPError as error:
        return error.headers["Location"]
    raise RuntimeError("no redirect")


def _total_size(url):
    request = urllib.request.Request(url, headers={"Range": "bytes=0-0"})
    with urllib.request.urlopen(request) as response:
        return int(response.headers["Content-Range"].rsplit("/", 1)[1])


def _fetch(url, path, start, end):
    request = urllib.request.Request(url, headers={"Range": f"bytes={start}-{end}"})
    descriptor = os.open(path, os.O_WRONLY)
    try:
        with urllib.request.urlopen(request, timeout=600) as response:
            offset = start
            while True:
                chunk = response.read(4 << 20)
                if not chunk:
                    break
                os.pwrite(descriptor, chunk, offset)
                offset += len(chunk)
        if offset != end + 1:
            raise RuntimeError(f"short range {start}-{end}: {offset}")
    finally:
        os.close(descriptor)


def _unzip(zipped, destination):
    with zipfile.ZipFile(zipped) as archive:
        member = archive.namelist()[0]
        with archive.open(member) as source, open(destination, "wb") as target:
            while True:
                chunk = source.read(16 << 20)
                if not chunk:
                    break
                target.write(chunk)


def _main():
    name, destination, connections = sys.argv[1], sys.argv[2], int(sys.argv[3])
    began = time.monotonic()
    if name.isdigit():
        url = _blob_url(name)
    else:
        artifacts = _api(f"actions/runs/{RUN}/artifacts?per_page=100")["artifacts"]
        url = _blob_url(next(item for item in artifacts if item["name"] == name)["id"])
    size = _total_size(url)
    zipped = destination + ".zip"
    with open(zipped, "wb") as handle:
        handle.truncate(size)
    step = -(-size // connections)
    ranges = [(start, min(start + step, size) - 1) for start in range(0, size, step)]
    with concurrent.futures.ThreadPoolExecutor(connections) as pool:
        for future in [pool.submit(_fetch, url, zipped, *part) for part in ranges]:
            future.result()
    fetched = time.monotonic()
    with open(zipped, "rb") as handle:
        zipped_file = handle.read(4) == b"PK\x03\x04"
    if zipped_file:
        _unzip(zipped, destination)
        os.remove(zipped)
    else:
        os.replace(zipped, destination)
    done = time.monotonic()
    print(
        f"ci2-fetch {name}: {size} bytes over {connections} connections, "
        f"download {fetched - began:.1f} s ({size / (fetched - began) / 1e6:.1f} MB/s), "
        f"unzip {done - fetched:.1f} s"
    )


if __name__ == "__main__":
    _main()
