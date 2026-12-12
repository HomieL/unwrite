"""Local stand-ins for AWS event delivery, for tests and the simulation.

`ObjectEventTap` plays S3 -> EventBridge: attached to S3 clients, it emits the events S3 would
send for each successful write, in EventBridge's shape, with increasing sequencers. (Like
`capture.StreamPoller` for DynamoDB Streams.)

`guard_copy` adds the conditional-copy check that moto does not implement: on AWS, CopyObject
honours If-Match / If-None-Match on the destination (verified on a real bucket); moto ignores
them. The check runs in the caller's thread, which is atomic in the single-threaded simulation.
"""

from __future__ import annotations

import datetime as dt
import itertools
from typing import Any, Callable

from botocore.exceptions import ClientError


class ObjectEventTap:
    def __init__(self, clock: Callable[[], int] | None = None):
        self.clock = clock
        self.events: list[dict[str, Any]] = []
        self._seq = itertools.count(1)

    def attach(self, client: Any) -> Any:
        client.meta.events.register("before-parameter-build.s3", self._before)
        client.meta.events.register("after-call.s3", self._after)
        return client

    def _before(self, params: dict[str, Any], context: dict, **_: Any) -> None:
        context["uw_tap"] = (params.get("Bucket"), params.get("Key"), params.get("VersionId"))

    def _after(self, http_response: Any, parsed: dict[str, Any], model: Any, context: dict, **_: Any) -> None:
        if parsed.get("Error"):
            return
        bucket, key, version = context.get("uw_tap", (None, None, None))
        op = model.name
        if op in ("PutObject", "CopyObject", "CompleteMultipartUpload"):
            etag = parsed.get("ETag") or parsed.get("CopyObjectResult", {}).get("ETag")
            self._emit("Object Created", bucket, key, parsed.get("VersionId"), etag=etag)
        elif op == "DeleteObject" and not version and parsed.get("DeleteMarker"):
            self._emit("Object Deleted", bucket, key, parsed.get("VersionId"), deletion="Delete Marker Created")
        elif op == "DeleteObjects":
            for d in parsed.get("Deleted", []):
                if d.get("DeleteMarker") and not d.get("VersionId"):
                    self._emit("Object Deleted", bucket, d["Key"], d.get("DeleteMarkerVersionId"),
                               deletion="Delete Marker Created")

    def _emit(self, kind: str, bucket: str, key: str, version: str | None, etag: str | None = None,
              deletion: str | None = None) -> None:
        ms = self.clock() if self.clock else int(dt.datetime.now(dt.UTC).timestamp() * 1000)
        detail: dict[str, Any] = {"bucket": {"name": bucket},
                                  "object": {"key": key, "version-id": version, "etag": (etag or "").strip('"'),
                                             "sequencer": f"{next(self._seq):018X}"}}
        if deletion:
            detail["deletion-type"] = deletion
        self.events.append({"detail-type": kind, "source": "aws.s3",
                            "time": dt.datetime.fromtimestamp(ms / 1000, dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
                            "detail": detail})

    def drain(self) -> list[dict[str, Any]]:
        out, self.events = self.events, []
        return out


def guard_copy(client: Any) -> Any:
    """Enforce CopyObject's destination If-Match / If-None-Match (moto ignores them)."""

    def check(params: dict[str, Any], **_: Any) -> None:
        im, inm = params.get("IfMatch"), params.get("IfNoneMatch")
        if not im and not inm:
            return
        try:
            cur = client.head_object(Bucket=params["Bucket"], Key=params["Key"])["ETag"]
        except ClientError:
            cur = None
        if (im and cur != im) or (inm == "*" and cur is not None):
            raise ClientError({"Error": {"Code": "PreconditionFailed", "Message": "At least one of the "
                                         "pre-conditions you specified did not hold"},
                               "ResponseMetadata": {"HTTPStatusCode": 412}}, "CopyObject")

    client.meta.events.register("before-parameter-build.s3.CopyObject", check)
    return client
