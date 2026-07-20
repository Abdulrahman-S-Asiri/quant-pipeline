import os
from pathlib import Path
from urllib.parse import quote, urlencode

import requests


DEFAULT_HDFS_BASE_URL = "http://localhost:9870/webhdfs/v1"
DEFAULT_HDFS_USER = "airflow"
MARKET_HDFS_ROOT = "/warehouse/market"


class WebHdfsClient:
    def __init__(self, base_url=None, user=None, timeout=30):
        self.base_url = (base_url or os.getenv("HDFS_WEBHDFS_URL") or DEFAULT_HDFS_BASE_URL).rstrip("/")
        self.user = user or os.getenv("HDFS_USER", DEFAULT_HDFS_USER)
        self.timeout = timeout

    def _url(self, path, params):
        clean_path = "/" + str(path).strip("/")
        encoded_path = quote(clean_path, safe="/")
        query = urlencode({"user.name": self.user, **params})
        return f"{self.base_url}{encoded_path}?{query}"

    def _request(self, method, path, params, **kwargs):
        response = requests.request(
            method,
            self._url(path, params),
            timeout=self.timeout,
            **kwargs,
        )
        if response.status_code >= 400:
            raise RuntimeError(f"WebHDFS {method} {path} failed: {response.text}")
        return response

    def mkdirs(self, path):
        return self._request("PUT", path, {"op": "MKDIRS"}).json()

    def delete(self, path, recursive=True, missing_ok=True):
        response = requests.delete(
            self._url(path, {"op": "DELETE", "recursive": str(recursive).lower()}),
            timeout=self.timeout,
        )
        if response.status_code == 404 and missing_ok:
            return {"boolean": False}
        if response.status_code >= 400:
            raise RuntimeError(f"WebHDFS DELETE {path} failed: {response.text}")
        return response.json()

    def upload_file(self, local_path, hdfs_path, overwrite=True):
        local_path = Path(local_path)
        create_response = requests.put(
            self._url(
                hdfs_path,
                {"op": "CREATE", "overwrite": str(overwrite).lower()},
            ),
            allow_redirects=False,
            timeout=self.timeout,
        )
        if create_response.status_code != 307:
            raise RuntimeError(
                f"WebHDFS CREATE {hdfs_path} failed: {create_response.text}"
            )

        with local_path.open("rb") as handle:
            upload_response = requests.put(
                create_response.headers["Location"],
                data=handle,
                headers={"Content-Type": "application/octet-stream"},
                timeout=self.timeout,
            )

        if upload_response.status_code not in {200, 201}:
            raise RuntimeError(
                f"WebHDFS upload {hdfs_path} failed: {upload_response.text}"
            )

        return hdfs_path


def upload_market_warehouse(local_paths, client=None):
    client = client or WebHdfsClient()
    client.mkdirs(MARKET_HDFS_ROOT)

    datasets = {
        "symbols": local_paths["symbols_file"],
        "prices": local_paths["prices_file"],
    }

    for name, local_file in datasets.items():
        hdfs_dir = f"{MARKET_HDFS_ROOT}/{name}"
        client.delete(hdfs_dir, recursive=True, missing_ok=True)
        client.mkdirs(hdfs_dir)
        client.upload_file(local_file, f"{hdfs_dir}/{Path(local_file).name}")

    return {name: f"{MARKET_HDFS_ROOT}/{name}" for name in datasets}
